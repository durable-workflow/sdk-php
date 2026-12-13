# Avro JSON Value vectors

`avro-json-value-v1.json` is byte-identical to durable-workflow/server commit
`dadc8e016634b5acc52d6dfe80f44b8ab234a5e8`, path
`tests/Fixtures/Codec/avro-json-value-v1.json`:

- Git blob: `a23845724cddf6272b191ca15e2c878d2be419fc`
- SHA-256: `4e92cd40b63e946b6761ea5ca8fc85257ebe92df7af665e1e52f803b1e7e606f`
- Size: 11,026 bytes; 26 valid and 40 invalid vectors.

It is the shared fixture of the cross-SDK Avro JSON design (server#1598).
`AvroJsonCodecTest` converts every valid vector both ways (Avro JSON text to the
exact canonical wire bytes, and the wire bytes back to an Avro JSON datum that
reads back to the same bytes), and refuses every invalid vector with the
Server's error name. Replace the file only with a newer byte-for-byte copy, and
update the commit and SHA-256 here and in the test.
