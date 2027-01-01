import { readAvro, writeAvro, type AvroSchema } from 'avro-type';

const schema: AvroSchema = {
  type: 'record',
  name: 'Item',
  fields: [
    { name: 'name', type: 'string' },
    { name: 'quantity', type: 'long' },
  ],
};

const bytes = writeAvro(schema, [
  { name: 'item-1', quantity: 42n },
]);

const file = readAvro(bytes);
for (const item of file.records) {
  console.log(item); // Item { name: 'item-1', quantity: 42n }
}
