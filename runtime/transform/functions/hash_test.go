package functions

import "testing"

func TestHashVectors(t *testing.T) {
	ctx := Context{}
	cases := []struct {
		name string
		args []any
		want string
	}{
		{"MD5", []any{""}, "d41d8cd98f00b204e9800998ecf8427e"},
		{"MD5", []any{"abc"}, "900150983cd24fb0d6963f7d28e17f72"},
		{"SHA1", []any{"abc"}, "a9993e364706816aba3e25717850c26c9cd0d89d"},
		{"SHA224", []any{"abc"}, "23097d223405d8228642a477bda255b32aadbce4bda0b3f7e36c9da7"},
		{"SHA256", []any{"abc"}, "ba7816bf8f01cfea414140de5dae2223b00361a396177a9cb410ff61f20015ad"},
		{"SHA384", []any{"abc"}, "cb00753f45a35e8bb5a03d699ac65007272c32ab0eded1631a8b605a43ff5bed8086072ba1e7cc2358baeca134c825a7"},
		{"SHA512", []any{"abc"}, "ddaf35a193617abacc417349ae20413112e6fa4e89a97ea20a9eeee64b55d39a2192992a274fc1a836ba3c23a3feebbd454d4423643ce80e2a9ac94fa54ca49f"},
		{"SHA2", []any{"abc", int64(256)}, "ba7816bf8f01cfea414140de5dae2223b00361a396177a9cb410ff61f20015ad"},
		{"SHA2", []any{"abc", int64(0)}, "ba7816bf8f01cfea414140de5dae2223b00361a396177a9cb410ff61f20015ad"},
		{"SHA2", []any{"abc", int64(224)}, "23097d223405d8228642a477bda255b32aadbce4bda0b3f7e36c9da7"},
		{"MD5", []any{"中国"}, "c13dceabcb143acd6c9298265d618a9f"},
	}
	for _, tc := range cases {
		got, err := Call(ctx, tc.name, tc.args)
		if err != nil || got != tc.want {
			t.Fatalf("%s%v=%v err=%v want %s", tc.name, tc.args, got, err, tc.want)
		}
	}
	if got, err := Call(ctx, "MD5", []any{nil}); err != nil || got != nil {
		t.Fatalf("MD5 null %v %v", got, err)
	}
}

func TestHMACVectors(t *testing.T) {
	ctx := Context{}
	// RFC 2202 / RFC 4231 style short vectors.
	cases := []struct {
		name string
		msg  string
		key  string
		want string
	}{
		{"HMAC_MD5", "Hi There", "\x0b\x0b\x0b\x0b\x0b\x0b\x0b\x0b\x0b\x0b\x0b\x0b\x0b\x0b\x0b\x0b", "9294727a3638bb1c13f48ef8158bfc9d"},
		{"HMAC_SHA1", "Hi There", "\x0b\x0b\x0b\x0b\x0b\x0b\x0b\x0b\x0b\x0b\x0b\x0b\x0b\x0b\x0b\x0b\x0b\x0b\x0b\x0b", "b617318655057264e28bc0b6fb378c8ef146be00"},
		{"HMAC_SHA256", "Hi There", "\x0b\x0b\x0b\x0b\x0b\x0b\x0b\x0b\x0b\x0b\x0b\x0b\x0b\x0b\x0b\x0b\x0b\x0b\x0b\x0b", "b0344c61d8db38535ca8afceaf0bf12b881dc200c9833da726e9376c2e32cff7"},
	}
	for _, tc := range cases {
		got, err := Call(ctx, tc.name, []any{tc.msg, tc.key})
		if err != nil || got != tc.want {
			t.Fatalf("%s=%v err=%v want %s", tc.name, got, err, tc.want)
		}
	}
	for _, name := range []string{"HMAC_SHA224", "HMAC_SHA384", "HMAC_SHA512"} {
		got, err := Call(ctx, name, []any{"abc", "key"})
		if err != nil {
			t.Fatalf("%s: %v", name, err)
		}
		text, _ := got.(string)
		if len(text) == 0 {
			t.Fatalf("%s empty", name)
		}
		again, _ := Call(ctx, name, []any{"abc", "key"})
		if again != got {
			t.Fatalf("%s not stable", name)
		}
	}
	if got, err := Call(ctx, "HMAC_SHA256", []any{nil, "k"}); err != nil || got != nil {
		t.Fatalf("HMAC null %v %v", got, err)
	}
}

func TestHexUnhexCRC32(t *testing.T) {
	ctx := Context{}
	got, err := Call(ctx, "HEX", []any{"Hi"})
	if err != nil || got != "4869" {
		t.Fatalf("HEX=%v err=%v", got, err)
	}
	got, err = Call(ctx, "HEX", []any{int64(255)})
	if err != nil || got != "FF" {
		t.Fatalf("HEX(255)=%v err=%v", got, err)
	}
	got, err = Call(ctx, "HEX", []any{"255"})
	if err != nil || got != "323535" {
		t.Fatalf("HEX('255')=%v err=%v", got, err)
	}
	raw, err := Call(ctx, "UNHEX", []any{"4869"})
	if err != nil {
		t.Fatal(err)
	}
	if string(raw.([]byte)) != "Hi" {
		t.Fatalf("UNHEX=%v", raw)
	}
	if _, err := Call(ctx, "UNHEX", []any{"xyz"}); err == nil {
		t.Fatal("UNHEX should reject invalid hex")
	}
	crc, err := Call(ctx, "CRC32", []any{"123456789"})
	if err != nil || crc != int64(0xCBF43926) {
		t.Fatalf("CRC32=%v err=%v", crc, err)
	}
}
