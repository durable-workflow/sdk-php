# Avro Value framing vectors

`avro-value-framing-v1.json` is byte-identical to
[`conformance/payloads/avro-value-framing-v1.json`](https://github.com/durable-workflow/.github/blob/main/conformance/payloads/avro-value-framing-v1.json)
in durable-workflow/.github:

- Git blob: `47ac111f4cc6ede310252986dd8276c80e567035`
- SHA-256: `2680b738cbffc918e764195c5bfc2e96bf90fe75d0a81d7f31c1249e32b60245`
- Size: 4,237 bytes; 5 valid and 12 invalid vectors.

A frame holds exactly one Value datum in canonical base64.
`AvroPayloadCodecTest` decodes every valid vector and re-encodes it to the
same blob, and refuses every invalid vector (bytes left over after the datum, a
datum cut short, and non-canonical base64 text) with `invalid_payload_framing`.
