package functions

import (
	"crypto/hmac"
	"crypto/md5"
	"crypto/sha1"
	"crypto/sha256"
	"crypto/sha512"
	"encoding/hex"
	"hash"
	"hash/crc32"
	"strconv"
	"strings"
)

func registerHashes() {
	Register(Func{Name: "MD5", MinArgs: 1, MaxArgs: 1, ReturnType: TypeString, Eval: hashEval("MD5", md5.New)})
	Register(Func{Name: "SHA1", MinArgs: 1, MaxArgs: 1, ReturnType: TypeString, Eval: hashEval("SHA1", sha1.New)})
	Register(Func{Name: "SHA224", MinArgs: 1, MaxArgs: 1, ReturnType: TypeString, Eval: hashEval("SHA224", sha256.New224)})
	Register(Func{Name: "SHA256", MinArgs: 1, MaxArgs: 1, ReturnType: TypeString, Eval: hashEval("SHA256", sha256.New)})
	Register(Func{Name: "SHA384", MinArgs: 1, MaxArgs: 1, ReturnType: TypeString, Eval: hashEval("SHA384", sha512.New384)})
	Register(Func{Name: "SHA512", MinArgs: 1, MaxArgs: 1, ReturnType: TypeString, Eval: hashEval("SHA512", sha512.New)})
	Register(Func{Name: "SHA2", MinArgs: 2, MaxArgs: 2, ReturnType: TypeString, Eval: evalSHA2})
	Register(Func{Name: "HMAC_MD5", MinArgs: 2, MaxArgs: 2, ReturnType: TypeString, Eval: hmacEval("HMAC_MD5", md5.New)})
	Register(Func{Name: "HMAC_SHA1", MinArgs: 2, MaxArgs: 2, ReturnType: TypeString, Eval: hmacEval("HMAC_SHA1", sha1.New)})
	Register(Func{Name: "HMAC_SHA224", MinArgs: 2, MaxArgs: 2, ReturnType: TypeString, Eval: hmacEval("HMAC_SHA224", sha256.New224)})
	Register(Func{Name: "HMAC_SHA256", MinArgs: 2, MaxArgs: 2, ReturnType: TypeString, Eval: hmacEval("HMAC_SHA256", sha256.New)})
	Register(Func{Name: "HMAC_SHA384", MinArgs: 2, MaxArgs: 2, ReturnType: TypeString, Eval: hmacEval("HMAC_SHA384", sha512.New384)})
	Register(Func{Name: "HMAC_SHA512", MinArgs: 2, MaxArgs: 2, ReturnType: TypeString, Eval: hmacEval("HMAC_SHA512", sha512.New)})
	Register(Func{Name: "HEX", MinArgs: 1, MaxArgs: 1, ReturnType: TypeString, Eval: evalHex})
	Register(Func{Name: "UNHEX", MinArgs: 1, MaxArgs: 1, ReturnType: TypeBinary, Eval: evalUnhex})
	Register(Func{Name: "CRC32", MinArgs: 1, MaxArgs: 1, ReturnType: TypeBigInt, Eval: evalCRC32})
}

func hashEval(name string, newHash func() hash.Hash) func(Context, []any) (any, error) {
	return func(_ Context, args []any) (any, error) {
		if isNull(args[0]) {
			return nil, nil
		}
		h := newHash()
		_, _ = h.Write(asBytes(args[0]))
		return hex.EncodeToString(h.Sum(nil)), nil
	}
}

func hmacEval(name string, newHash func() hash.Hash) func(Context, []any) (any, error) {
	return func(_ Context, args []any) (any, error) {
		if isNull(args[0]) || isNull(args[1]) {
			return nil, nil
		}
		mac := hmac.New(newHash, asBytes(args[1]))
		_, _ = mac.Write(asBytes(args[0]))
		return hex.EncodeToString(mac.Sum(nil)), nil
	}
}

func evalSHA2(_ Context, args []any) (any, error) {
	if isNull(args[0]) || isNull(args[1]) {
		return nil, nil
	}
	bits, err := asInt64("SHA2", args[1])
	if err != nil {
		return nil, err
	}
	if bits == 0 {
		bits = 256
	}
	var newHash func() hash.Hash
	switch bits {
	case 224:
		newHash = sha256.New224
	case 256:
		newHash = sha256.New
	case 384:
		newHash = sha512.New384
	case 512:
		newHash = sha512.New
	default:
		return nil, errf("SHA2", "unsupported bit length %d", bits)
	}
	h := newHash()
	_, _ = h.Write(asBytes(args[0]))
	return hex.EncodeToString(h.Sum(nil)), nil
}

func evalHex(_ Context, args []any) (any, error) {
	if isNull(args[0]) {
		return nil, nil
	}
	switch typed := args[0].(type) {
	case int:
		return hexUint(uint64(int64(typed))), nil
	case int32:
		return hexUint(uint64(int64(typed))), nil
	case int64:
		return hexUint(uint64(typed)), nil
	case uint32:
		return hexUint(uint64(typed)), nil
	case uint64:
		return hexUint(typed), nil
	default:
		return strings.ToUpper(hex.EncodeToString(asBytes(args[0]))), nil
	}
}

func hexUint(n uint64) string {
	return strings.ToUpper(strconv.FormatUint(n, 16))
}

func evalUnhex(_ Context, args []any) (any, error) {
	if isNull(args[0]) {
		return nil, nil
	}
	s, err := asText("UNHEX", args[0])
	if err != nil {
		return nil, err
	}
	if len(s)%2 != 0 {
		return nil, errf("UNHEX", "odd-length hex string")
	}
	out, err := hex.DecodeString(s)
	if err != nil {
		return nil, errf("UNHEX", "invalid hex")
	}
	return out, nil
}

func evalCRC32(_ Context, args []any) (any, error) {
	if isNull(args[0]) {
		return nil, nil
	}
	return int64(crc32.ChecksumIEEE(asBytes(args[0]))), nil
}
