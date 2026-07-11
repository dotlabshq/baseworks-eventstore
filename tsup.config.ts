import { defineConfig } from 'tsup'

export default defineConfig({
  entry: {
    index: 'src/index.ts',
    'http-client': 'src/http-client.ts',
    'schema/sqlite/index': 'src/schema/sqlite/index.ts',
    'schema/pg/index': 'src/schema/pg/index.ts',
  },
  format: ['esm'],
  dts: true,
  clean: true,
  external: ['drizzle-orm', 'zod', '@libsql/client'],
})
