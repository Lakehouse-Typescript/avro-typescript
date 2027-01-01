# Avro TypeScript features

[Project overview](README.md) · [Quick start](README.md#quick-start) · [Guide](GUIDE.md)

## Read containers

- Inspect the writer schema and file metadata before iterating records.
- Apply a reader schema to resolve differences between stored and requested fields.

## Read individual messages

- [Compile a writer and reader schema together](docs/api.md#encode-individual-datums) to handle renamed fields, defaults and type promotions.

## Stream large files

- Read ranges from a remote object and decode one block at a time.
- Write blocks from synchronous or asynchronous inputs and cancel a stream with an abort signal.

## Validate records

- Supply a record decoder to infer the application type of each row.
- Use the record index and original cause to locate invalid input.

[Choose a reader](README.md#choose-a-reader) · [Validate records as you read](GUIDE.md#validate-records-as-you-read) · [API guide](docs/api.md)
