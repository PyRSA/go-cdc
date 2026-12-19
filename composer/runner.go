// Package composer loads a pipeline and applies transform, route, and checkpoint rules.
package composer

import (
	"context"
	"fmt"
	"strings"
	"time"

	"github.com/PyRSA/go-cdc/common/event"
	"github.com/PyRSA/go-cdc/common/logfmt"
	"github.com/PyRSA/go-cdc/common/schema"
	"github.com/PyRSA/go-cdc/composer/definition"
	"github.com/PyRSA/go-cdc/connector/sink"
	"github.com/PyRSA/go-cdc/connector/source"
	"github.com/PyRSA/go-cdc/runtime/checkpoint"
	"github.com/PyRSA/go-cdc/runtime/route"
	"github.com/PyRSA/go-cdc/runtime/schemaevol"
	"github.com/PyRSA/go-cdc/runtime/transform"
)

// SpillFiles removes per-table spill artifacts after a durable checkpoint save.
type SpillFiles interface {
	Remove(id string) error
}

// Run reads capture messages, writes them through one sink, and replaces the
// checkpoint file on the configured interval and on shutdown.
func Run(ctx context.Context, pipe *definition.Pipeline, msgs <-chan source.Message, sk sink.Sink, store checkpoint.Store, state checkpoint.State, spill SpillFiles) error {
	state.Normalize()
	rules, err := transform.CompileZone(pipe.Transforms, pipe.Source.TimeZone)
	if err != nil {
		return err
	}
	routes, err := route.Compile(pipe.Routes, pipe.Runtime.RouteMode)
	if err != nil {
		return err
	}
	interval := pipe.Checkpoint.Interval
	if interval <= 0 {
		interval = 10 * time.Second
	}
	ticker := time.NewTicker(interval)
	defer ticker.Stop()
	statusTicker := time.NewTicker(statusInterval)
	defer statusTicker.Stop()
	var batchTick <-chan time.Time
	if pipe.Sink.WriteBatchEvery > 0 {
		batchTicker := time.NewTicker(pipe.Sink.WriteBatchEvery)
		defer batchTicker.Stop()
		batchTick = batchTicker.C
	}

	pipelineLog := logfmt.Module("pipeline")
	checkpointLog := logfmt.Module("checkpoint")
	sinkLog := logfmt.Module("sink")
	stats := &runStats{startedAt: time.Now(), prevAt: time.Now()}
	stats.noteProcessed(clonePosition(state.AckedOffset))
	if state.AckedOffset != nil {
		// Treat the loaded file as the last known durable position until the first save.
		stats.checkpointPos = clonePosition(state.AckedOffset)
	}

	pipelineLog.Info("Pipeline started", "name", pipe.Runtime.Name, "sink", pipe.Sink.Type)

	var batch []event.Event
	flush := func() error {
		// Always Flush so out-of-band sink writes (e.g. Kafka ApplySchema DDL)
		// are acknowledged before checkpoint, even when the DML batch is empty.
		pendingRows := countRowEvents(batch)
		if len(batch) > 0 {
			if err := sk.Write(batch); err != nil {
				stats.sinkErrors++
				stats.sinkFailedBatches++
				sinkLog.Error("Failed to write batch",
					"sink", pipe.Sink.Type, "rows", pendingRows, "error", err)
				return err
			}
			batch = batch[:0]
		}
		started := time.Now()
		if err := sk.Flush(); err != nil {
			stats.sinkErrors++
			stats.sinkFailedBatches++
			stats.lastFlushDuration = time.Since(started)
			sinkLog.Error("Failed to flush sink",
				"sink", pipe.Sink.Type, "rows", pendingRows, "error", err)
			return err
		}
		stats.lastFlushDuration = time.Since(started)
		// Count only after Flush succeeds. A Write that later fails in Flush is
		// not durable yet, so it must not appear as a flushed row.
		stats.sinkRows += int64(pendingRows)
		return nil
	}
	save := func() error {
		if err := flush(); err != nil {
			return err
		}
		snapshot := clonePosition(state.AckedOffset)
		started := time.Now()
		if err := store.Save(state); err != nil {
			stats.noteCheckpointFailure()
			checkpointLog.Error("Failed to save checkpoint",
				"position", formatPosition(snapshot), "error", err)
			return err
		}
		elapsed := time.Since(started)
		stats.noteCheckpointSuccess(snapshot, time.Now(), elapsed)
		checkpointLog.Debug("Checkpoint saved successfully",
			"position", formatPosition(snapshot), "elapsed", elapsed.String())
		return nil
	}
	emitStatus := func() {
		now := time.Now()
		pipelineLog.Info(stats.statusMessage(pipe.Runtime.Name), "name", pipe.Runtime.Name)
		stats.markStatusEmitted(now)
	}

	for {
		select {
		case <-ctx.Done():
			return save()
		case <-ticker.C:
			if err := save(); err != nil {
				return err
			}
		case <-statusTicker.C:
			emitStatus()
		case <-batchTick:
			if err := flush(); err != nil {
				return err
			}
		case msg, ok := <-msgs:
			if !ok {
				return save()
			}
			if msg.Err != nil {
				stats.sourceErrors++
				logfmt.Module("source").Error("Source capture failed", "error", msg.Err)
				if err := save(); err != nil {
					return err
				}
				return msg.Err
			}
			stats.events++
			if msg.Event != nil {
				stats.lastEventAt = time.Now()
				switch msg.Event.Op {
				case event.OpDDL:
					stats.ddl++
				case event.OpRead, event.OpCreate, event.OpUpdate, event.OpDelete:
					stats.rows++
				}
			}
			if msg.Schema != nil || (msg.Event != nil && msg.Event.Op == event.OpDDL) {
				// A schema change must not overtake the rows that came before it.
				// Every sink gets this drain, not only PostgreSQL: an ALTER can add
				// a NOT NULL column that the pending rows do not carry, and writing
				// those rows after the ALTER fails them with "field doesn't have a
				// default value". PostgreSQL needs it for a second reason: it applies
				// DDL in its own transaction, so an unflushed batch would be written
				// against the shape the statement is changing.
				if err := flush(); err != nil {
					return err
				}
			}
			if err := applyMessage(pipe, rules, routes, sk, &state, &batch, msg, save, spill); err != nil {
				pipelineLog.Error("Failed to apply message", "error", err)
				return err
			}
			if msg.Position != nil {
				stats.noteProcessed(&checkpoint.Position{
					File: msg.Position.File, Pos: msg.Position.Pos, GTID: msg.Position.GTID,
				})
			}
			if msg.Split != nil || msg.Position != nil || msg.Watermark != nil || msg.Captured != "" || msg.SnapshotTable != "" || (pipe.Sink.WriteBatchSize > 0 && len(batch) >= pipe.Sink.WriteBatchSize) {
				if err := flush(); err != nil {
					return err
				}
			}
		}
	}
}

func applyMessage(pipe *definition.Pipeline, rules *transform.Set, routes *route.Set, sk sink.Sink, state *checkpoint.State, batch *[]event.Event, msg source.Message, save func() error, spill SpillFiles) error {
	if msg.Watermark != nil && state.LowWatermark == nil {
		state.LowWatermark = &checkpoint.Position{File: msg.Watermark.File, Pos: msg.Watermark.Pos, GTID: msg.Watermark.GTID}
	}
	if msg.SnapshotTable != "" && msg.SnapshotMark != nil {
		state.AddSnapshot(msg.SnapshotTable, checkpoint.Position{
			File: msg.SnapshotMark.File, Pos: msg.SnapshotMark.Pos, GTID: msg.SnapshotMark.GTID,
		})
	}
	if msg.Schema != nil {
		if err := applyCatalog(pipe, rules, routes, sk, state, *msg.Schema); err != nil {
			return err
		}
	}
	if msg.Event != nil {
		if msg.Event.Op == event.OpDDL {
			return applyDDL(pipe, rules, routes, sk, state, *msg.Event, msg.Schema != nil)
		}
		projected, ok, err := rules.Apply(*msg.Event)
		if err != nil {
			return err
		}
		if ok {
			*batch = append(*batch, routes.Apply(projected)...)
		}
	}
	if msg.Split != nil {
		state.AddSplit(msg.Split.Table, checkpoint.Split{Low: msg.Split.Low, High: msg.Split.High})
	}
	if msg.Captured != "" {
		state.AddCaptured(msg.Captured)
		state.ClearSnapshot(msg.Captured)
		if save != nil {
			if err := save(); err != nil {
				return err
			}
		}
		if spill != nil {
			if err := spill.Remove(msg.Captured); err != nil {
				return err
			}
		}
	}
	if msg.Position != nil {
		state.AckedOffset = &checkpoint.Position{File: msg.Position.File, Pos: msg.Position.Pos, GTID: msg.Position.GTID}
	}
	if msg.CheckpointBarrier {
		if save != nil {
			if err := save(); err != nil {
				return err
			}
		}
		if msg.BarrierDone != nil {
			close(msg.BarrierDone)
		}
	}
	return nil
}

func applyCatalog(pipe *definition.Pipeline, rules *transform.Set, routes *route.Set, sk sink.Sink, state *checkpoint.State, table schema.Table) error {
	names := make([]string, len(table.Columns))
	for i, column := range table.Columns {
		names[i] = column.Name
	}
	if err := rules.Validate(table.Database, table.Table, names); err != nil {
		return err
	}
	if err := rules.ValidateSchema(table); err != nil {
		return err
	}
	if pipe.Sink.Type == "postgresql" {
		// The PostgreSQL sink resolves its schema the way its DML does: a matched
		// route names the schema, and nothing else does, so a MySQL database name
		// never becomes a schema by accident. The target is then either created
		// from the source definition or validated against it, and a failure stops
		// the job before a row is written into a table of the wrong shape.
		projected := rules.ProjectTable(table)
		routed := routes.Apply(event.Event{
			Database: table.Database, Table: table.Table,
			SourceDatabase: table.Database, SourceTable: table.Table,
		})
		for _, dst := range routed {
			sinkTable := projected
			sinkTable.Table = dst.Table
			sinkTable.Database = ""
			if dst.Routed {
				sinkTable.Database = dst.Database
			}
			if err := sk.CreateTable(sinkTable); err != nil {
				return err
			}
		}
		return nil
	}
	if pipe.Sink.Type == "doris" {
		// Doris must validate every routed table before it becomes writable.
		// Unlike the MySQL branch below, a failure stops the job.
		projected := rules.ProjectTable(table)
		routed := routes.Apply(event.Event{
			Database: table.Database, Table: table.Table,
			SourceDatabase: table.Database, SourceTable: table.Table,
		})
		for _, dst := range routed {
			sinkTable := projected
			sinkTable.Database = dst.Database
			sinkTable.Table = dst.Table
			if err := sk.CreateTable(sinkTable); err != nil {
				return err
			}
		}
		return nil
	}
	// A CatalogSink prepares its own structures and must fail the job when it
	// cannot: an unprepared sink would only fail later, after Checkpoint moved.
	if catalog, ok := sk.(CatalogSink); ok {
		targets := catalogTargets(rules, routes, table)
		if err := checkCatalogTargets(targets); err != nil {
			return fmt.Errorf("%s.%s: %w", table.Database, table.Table, err)
		}
		return catalog.PrepareCatalog(targets)
	}
	if pipe.Sink.Type != "mysql" || !pipe.Sink.AutoCreate {
		return nil
	}
	for _, sinkTable := range catalogTargets(rules, routes, table) {
		// Create is best-effort: failure must not exclude the table or stop the job.
		// A later Write against a missing table fails the job.
		_ = sk.CreateTable(sinkTable)
	}
	return nil
}

func applyDDL(pipe *definition.Pipeline, rules *transform.Set, routes *route.Set, sk sink.Sink, state *checkpoint.State, item event.Event, catalogApplied bool) error {
	routed := routes.Apply(item)
	for _, dst := range routed {
		decision := schemaevol.Decide(dst.DDL, ddlVisibility(rules, dst.SourceDatabase, dst.SourceTable), pipe.Sink.DropTruncate)
		if err := checkTransformDDL(rules, dst, decision); err != nil {
			return err
		}
		change := decision.Change
		change.Database = dst.Database
		change.Table = dst.Table
		change.DDL = schemaevol.RewriteTable(dst.DDL, dst.Database, dst.Table)
		if item.Change != nil {
			// Structured metadata recovered by the source. The sink must not
			// re-infer column type/nullability/default from DDL text.
			change.AddColumns = item.Change.AddColumns
			change.ColumnDef = item.Change.ColumnDef
		}
		if pipe.Sink.Type == "postgresql" {
			if err := applyPostgresDDL(sk, state, dst, decision, change, catalogApplied); err != nil {
				return err
			}
			continue
		}
		if pipe.Sink.Type == "stdout" || pipe.Sink.Type == "kafka" {
			// Keep Database/Table as the routed sink id (topic = DML). Envelope source.*
			// uses SourceDatabase/SourceTable from the capturing table.
			change.DDL = dst.DDL
			change.SourceTSMs = item.SourceTSMs
			change.SourceDatabase = dst.SourceDatabase
			change.SourceTable = dst.SourceTable
			if err := sk.ApplySchema(change); err != nil {
				return err
			}
			continue
		}
		if pipe.Sink.Type == "doris" {
			if err := applyDorisDDL(sk, state, dst, decision, change, catalogApplied); err != nil {
				return err
			}
			continue
		}
		if decision.Change.Action == schema.ActionCreate && pipe.Sink.AutoCreate {
			if catalogApplied {
				state.AddCaptured(dst.SourceID())
				continue
			}
			// Only the MySQL sink can create a table from the event's column names.
			// Every other sink prepares tables through the catalog path above, so a
			// CREATE without catalog metadata must not invent a sink table; the
			// following Write then fails instead of silently dropping rows.
			if pipe.Sink.Type != "mysql" || len(dst.Columns) == 0 {
				continue
			}
			table := schema.Table{Database: dst.Database, Table: dst.Table, Columns: columnsOf(dst), PrimaryKeys: dst.Keys}
			_ = sk.CreateTable(table)
			state.AddCaptured(dst.SourceID())
			continue
		}
		if decision.Execute {
			if err := sk.ApplySchema(change); err != nil {
				return err
			}
		}
	}
	return nil
}

// ddlVisibility returns the source columns used to decide whether a column DDL
// is visible. Nil means every source column is kept. An explicit projection
// with no source references must not use an empty list: Decide treats empty as
// every column visible.
func ddlVisibility(rules *transform.Set, database, table string) []string {
	refs := rules.ProjectionReferences(database, table)
	if refs == nil {
		return nil
	}
	if len(refs) == 0 {
		return []string{"\x00"}
	}
	return refs
}

// checkTransformDDL refuses column changes that Transform depends on when the
// current sink path cannot rebuild the output schema or refresh cached schema.
func checkTransformDDL(
	rules *transform.Set,
	dst event.Event,
	decision schemaevol.Decision,
) error {
	action := decision.Change.Action
	switch action {
	case schema.ActionAddColumn,
		schema.ActionDropColumn,
		schema.ActionRenameColumn,
		schema.ActionModifyColumn:
	default:
		return nil
	}

	database, table := dst.SourceDatabase, dst.SourceTable
	if database == "" {
		database, table = dst.Database, dst.Table
	}

	column := decision.Change.Column
	projRefs := rules.ProjectionReferences(database, table)
	filterRefs := rules.FilterReferences(database, table)

	// ProjectionReferences returns nil for *, omitted projection or no match.
	// An explicit projection with no source references returns non-nil empty.
	allColumns := projRefs == nil
	projHit := allColumns || containsFold(projRefs, column)
	filterHit := containsFold(filterRefs, column)

	// A rename affects references to either the old or the new source name.
	if action == schema.ActionRenameColumn {
		projHit = projHit || containsFold(projRefs, decision.Change.NewName)
		filterHit = filterHit || containsFold(filterRefs, decision.Change.NewName)
	}

	id := database + "." + table

	// Filter dependencies must be checked independently of Projection.
	// This also handles fields referenced by both Projection and Filter.
	// The current DDL event does not provide the complete updated source
	// schema, so the cached Filter schema cannot be safely refreshed here.
	if filterHit {
		switch action {
		case schema.ActionDropColumn, schema.ActionRenameColumn:
			return fmt.Errorf(
				"transform: %v on %s column %s invalidates filter references",
				action, id, column,
			)
		default:
			return fmt.Errorf(
				"transform: %v on %s column %s affects filter references; "+
					"transform schema cache cannot be refreshed from DDL event",
				action, id, column,
			)
		}
	}

	// Explicit projections cannot continue after a referenced source column
	// is dropped or renamed. Their configured source references remain
	// unchanged. Wildcard projection is different: its output follows the
	// source schema and can continue through the existing DDL path.
	if action == schema.ActionDropColumn ||
		action == schema.ActionRenameColumn {
		if projHit && !allColumns {
			return fmt.Errorf(
				"transform: %v on %s column %s affects explicit projection references; "+
					"dropping or renaming referenced source columns is unsupported",
				action, id, column,
			)
		}
		return nil
	}

	// An unrelated source column does not affect this projection.
	if !projHit {
		return nil
	}

	// Direct identity projections can continue using the existing source DDL
	// replay path for ADD/MODIFY. Computed or renamed outputs cannot safely
	// replay source DDL because the sink schema uses transformed output names.
	if rules.IdentityProjection(database, table) {
		return nil
	}

	return fmt.Errorf(
		"transform: %v on %s column %s affects projection references; "+
			"sink schema cannot replay source DDL for computed or renamed output columns",
		action, id, column,
	)
}

func containsFold(names []string, want string) bool {
	if want == "" {
		return false
	}
	for _, name := range names {
		if strings.EqualFold(name, want) {
			return true
		}
	}
	return false
}

// applyPostgresDDL hands one schema change to the PostgreSQL sink.
//
// The sink is the authority on what it may do: it knows the type mapping, the
// routed target, and the switches that authorise a change, so every kind except
// CREATE TABLE goes to it, including the ones it refuses. A refused or failed
// change stops the job before the checkpoint moves past the statement: the
// binlog position is recorded only after the message is applied, and the error
// path saves nothing, so a restart re-reads the same statement and asks the sink
// again instead of leaving the target behind with nothing to show for it. A
// change that did succeed is replayed the same way when the job stops before the
// next save, so the sink must treat a repeated DDL as a no-op.
func applyPostgresDDL(sk sink.Sink, state *checkpoint.State, dst event.Event, decision schemaevol.Decision, change schema.Change, catalogApplied bool) error {
	// The sink renders its own DDL from the structured change, so it needs the
	// source statement for diagnostics and the source table for the definition a
	// restated column is read from.
	change.DDL = dst.DDL
	change.SourceDatabase = dst.SourceDatabase
	change.SourceTable = dst.SourceTable
	if !dst.Routed {
		// No route named a schema: sink.schema applies, as it does for DML.
		change.Database = ""
	}
	switch decision.Change.Action {
	case schema.ActionCreate:
		if !catalogApplied {
			return fmt.Errorf("sink.postgresql: CREATE TABLE for %s arrived without a source table definition; the sink does not parse CREATE TABLE text", dst.SinkID())
		}
		// applyCatalog created or validated the table before this point, which is
		// also what makes the source table capturable.
		state.AddCaptured(dst.SourceID())
		return nil
	case schema.ActionAddColumn, schema.ActionDropColumn, schema.ActionRenameColumn, schema.ActionModifyColumn:
		if !decision.Execute {
			// The column is outside the projection, so the target never had it.
			return nil
		}
		return sk.ApplySchema(change)
	default:
		// DROP TABLE, TRUNCATE, index changes, and anything the classifier could not
		// name. The sink skips a plain secondary index and refuses the rest; the
		// dangerous-table switches are its configuration to enforce.
		return sk.ApplySchema(change)
	}
}

func columnsOf(item event.Event) []schema.Column {
	cols := make([]schema.Column, 0, len(item.Columns))
	for _, name := range item.Columns {
		cols = append(cols, schema.Column{Name: name, Type: "text", Nullable: true})
	}
	return cols
}

// applyDorisDDL keeps Doris DDL failures fatal. CREATE was already executed and
// validated by applyCatalog, so the table only becomes capturable afterwards.
// Anything the sink cannot reproduce must fail instead of being skipped.
func applyDorisDDL(sk sink.Sink, state *checkpoint.State, dst event.Event, decision schemaevol.Decision, change schema.Change, catalogApplied bool) error {
	switch decision.Change.Action {
	case schema.ActionCreate:
		if !catalogApplied {
			return fmt.Errorf("sink.doris: CREATE for %s arrived without a source table definition", dst.SourceID())
		}
		state.AddCaptured(dst.SourceID())
		return nil
	case schema.ActionAddColumn, schema.ActionDropColumn, schema.ActionRenameColumn, schema.ActionModifyColumn:
		if !decision.Execute {
			return nil
		}
		return sk.ApplySchema(change)
	case schema.ActionDropTable, schema.ActionTruncate:
		if !decision.Execute {
			// drop.truncate.enabled=false is an explicit opt-out.
			return nil
		}
		return fmt.Errorf("sink.doris: %s on %s is not supported in v1", decision.Change.Action, dst.SinkID())
	case schema.ActionIndex:
		if strings.Contains(strings.ToUpper(decision.Change.DDL), "PRIMARY") {
			return fmt.Errorf("sink.doris: primary key change on %s is not supported in v1: %s", dst.SinkID(), decision.Change.DDL)
		}
		// Secondary indexes are never created on the Doris target, so their
		// changes have no effect there.
		return nil
	default:
		return fmt.Errorf("sink.doris: schema change %s on %s is not supported in v1", decision.Change.Action, dst.SinkID())
	}
}
