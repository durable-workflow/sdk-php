# Avro JSON Value vectors

`avro-json-value-v2.json` is byte-identical to durable-workflow/server commit
`e40083a24c2a14d204fa54ec99d879b805beec06`, path
`tests/Fixtures/Codec/avro-json-value-v2.json`:

- Git blob: `4e7c0c9d1fab9c2c6d07568cea09df80b51834fd`
- SHA-256: `974c20d169f5c5927df2ef8f7da0d8cb62e35c403a589b6d3329d467e5361626`
- Size: 11,653 bytes; 28 valid and 40 invalid vectors.

It is the map-order revision of the shared fixture (server#1794): maps keep
their member order both ways. `nested-map-reversed` pins member-order bytes,
and `map-member-order-kept` and `map-sorted-members` are added.
`AvroJsonCodecTest` converts every valid vector both ways and exactly (Avro JSON
text to the exact wire bytes, and the wire bytes back to an Avro JSON datum with
the same members in the same order, which reads back to the same bytes), and
refuses every invalid vector with the Server's error name.

`avro-json-value-v1.json` is byte-identical to durable-workflow/server commit
`dadc8e016634b5acc52d6dfe80f44b8ab234a5e8`, path
`tests/Fixtures/Codec/avro-json-value-v1.json`:

- Git blob: `a23845724cddf6272b191ca15e2c878d2be419fc`
- SHA-256: `4e92cd40b63e946b6761ea5ca8fc85257ebe92df7af665e1e52f803b1e7e606f`
- Size: 11,026 bytes; 26 valid and 40 invalid vectors.

It is the first shared fixture of the cross-SDK Avro JSON design (server#1598),
whose wire bytes hold every map in UTF-8 key order. `AvroJsonCodecTest` keeps
checking it: every valid vector converts both ways, every invalid vector is
refused with the Server's error name. Its `nested-map-reversed` vector lists
the members out of key order, so the member-order conversion writes v2's bytes
for it; that one case is compared in canonical map order and by decoded value.

Replace either file only with a newer byte-for-byte copy, and update the commit
and SHA-256 here and in the test.
