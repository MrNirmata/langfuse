import { randomUUID } from "crypto";
import { describe, expect, it } from "vitest";
import {
  createEvent,
  createEventsCh,
  getEventsForBlobStorageExportParquet,
} from "@langfuse/shared/src/server";

// Parquet physical types from the file footer. ClickHouse writes Nullable(Float64)
// as DOUBLE and Nullable(Int64) as INT64; warehouse loads require those to match.
const PARQUET_PHYSICAL = {
  INT32: 1,
  INT64: 2,
  FLOAT: 4,
  DOUBLE: 5,
} as const;

const STOP = 0;
const TRUE = 1;
const FALSE = 2;
const BYTE = 3;
const I16 = 4;
const I32 = 5;
const I64 = 6;
const DOUBLE = 7;
const BINARY = 8;
const LIST = 9;
const SET = 10;
const MAP = 11;
const STRUCT = 12;

function readVarint(buf: Buffer, i: number): [number, number] {
  let n = 0;
  let shift = 0;
  while (true) {
    const b = buf[i++];
    n |= (b & 0x7f) << shift;
    if ((b & 0x80) === 0) return [n >>> 0, i];
    shift += 7;
  }
}

function zigzag32(n: number): number {
  return (n >>> 1) ^ -(n & 1);
}

function skip(buf: Buffer, i: number, type: number): number {
  if (type === TRUE || type === FALSE) return i;
  if (type === BYTE) return i + 1;
  if (type === I16 || type === I32 || type === I64) {
    return readVarint(buf, i)[1];
  }
  if (type === DOUBLE) return i + 8;
  if (type === BINARY) {
    const [len, ni] = readVarint(buf, i);
    return ni + len;
  }
  if (type === LIST || type === SET) {
    let size: number;
    let ni = i;
    const header = buf[ni++];
    const elemType = header & 0x0f;
    size = header >> 4;
    if (size === 15) [size, ni] = readVarint(buf, ni);
    for (let k = 0; k < size; k++) ni = skip(buf, ni, elemType);
    return ni;
  }
  if (type === MAP) {
    let [size, ni] = readVarint(buf, i);
    if (size === 0) return ni;
    const kv = buf[ni++];
    const keyType = kv >> 4;
    const valType = kv & 0x0f;
    for (let k = 0; k < size; k++) {
      ni = skip(buf, ni, keyType);
      ni = skip(buf, ni, valType);
    }
    return ni;
  }
  if (type === STRUCT) {
    let fieldId = 0;
    while (true) {
      const header = buf[i++];
      if (header === STOP) return i;
      const fieldType = header & 0x0f;
      const delta = header >> 4;
      if (delta === 0) {
        const [zz, ni] = readVarint(buf, i);
        fieldId = zigzag32(zz);
        i = ni;
      } else {
        fieldId += delta;
      }
      i = skip(buf, i, fieldType);
    }
  }
  throw new Error(`Unsupported parquet thrift type ${type}`);
}

function readI32(buf: Buffer, i: number): [number, number] {
  const [n, ni] = readVarint(buf, i);
  return [zigzag32(n), ni];
}

function readBinary(buf: Buffer, i: number): [string, number] {
  const [len, ni] = readVarint(buf, i);
  return [buf.subarray(ni, ni + len).toString("utf8"), ni + len];
}

function readStruct(
  buf: Buffer,
  i: number,
  handlers: Record<
    number,
    (buf: Buffer, i: number, type: number) => [unknown, number]
  >,
): [Record<number, unknown>, number] {
  let fieldId = 0;
  const out: Record<number, unknown> = {};
  while (true) {
    const header = buf[i++];
    if (header === STOP) return [out, i];
    const fieldType = header & 0x0f;
    const delta = header >> 4;
    if (delta === 0) {
      const [zz, ni] = readVarint(buf, i);
      fieldId = zigzag32(zz);
      i = ni;
    } else {
      fieldId += delta;
    }
    const handler = handlers[fieldId];
    if (handler) {
      const [value, ni] = handler(buf, i, fieldType);
      out[fieldId] = value;
      i = ni;
    } else {
      i = skip(buf, i, fieldType);
    }
  }
}

function parquetPhysicalTypes(buf: Buffer): Record<string, number> {
  if (
    buf.subarray(0, 4).toString() !== "PAR1" ||
    buf.subarray(buf.length - 4).toString() !== "PAR1"
  ) {
    throw new Error("Buffer is not a Parquet file");
  }
  const footerLen = buf.readUInt32LE(buf.length - 8);
  const footer = buf.subarray(buf.length - 8 - footerLen, buf.length - 8);
  const [meta] = readStruct(footer, 0, {
    2: (b, i) => {
      let size: number;
      let ni = i;
      const header = b[ni++];
      size = header >> 4;
      if (size === 15) [size, ni] = readVarint(b, ni);
      const elems: Array<Record<number, unknown>> = [];
      for (let k = 0; k < size; k++) {
        const [elem, nni] = readStruct(b, ni, {
          1: (bb, ii) => readI32(bb, ii),
          4: (bb, ii) => readBinary(bb, ii),
        });
        elems.push(elem);
        ni = nni;
      }
      return [elems, ni];
    },
  });
  const types: Record<string, number> = {};
  for (const elem of (meta[2] as Array<Record<number, unknown>>) ?? []) {
    if (typeof elem[4] === "string" && typeof elem[1] === "number") {
      types[elem[4]] = elem[1];
    }
  }
  return types;
}

async function collect(stream: NodeJS.ReadableStream): Promise<Buffer> {
  const chunks: Buffer[] = [];
  for await (const chunk of stream) {
    chunks.push(Buffer.isBuffer(chunk) ? chunk : Buffer.from(chunk));
  }
  return Buffer.concat(chunks);
}

async function exportEventsParquet(
  projectId: string,
  from: Date,
  to: Date,
): Promise<Buffer> {
  const { stream } = await getEventsForBlobStorageExportParquet(
    projectId,
    from,
    to,
    undefined,
    true, // seconds, matching integrations created on/after 2026-04-01
  );
  return collect(stream);
}

describe("events blob export Parquet latency schema", () => {
  it("writes DOUBLE latency columns for empty and nonempty observations_v2 files", async () => {
    const emptyProjectId = randomUUID();
    const nonemptyProjectId = randomUUID();
    const from = new Date("2020-01-01T00:00:00.000Z");
    const to = new Date("2030-01-01T00:00:00.000Z");
    const startMs = Date.parse("2026-06-01T00:00:00.000Z");

    await createEventsCh([
      createEvent({
        project_id: nonemptyProjectId,
        trace_id: randomUUID(),
        type: "GENERATION",
        name: "parquet-schema-event",
        start_time: startMs * 1000,
        end_time: (startMs + 1500) * 1000,
        completion_start_time: (startMs + 250) * 1000,
      }),
    ]);

    const emptyTypes = parquetPhysicalTypes(
      await exportEventsParquet(emptyProjectId, from, to),
    );
    const nonemptyTypes = parquetPhysicalTypes(
      await exportEventsParquet(nonemptyProjectId, from, to),
    );

    expect(emptyTypes.latency).toBe(PARQUET_PHYSICAL.DOUBLE);
    expect(emptyTypes.time_to_first_token).toBe(PARQUET_PHYSICAL.DOUBLE);
    expect(nonemptyTypes.latency).toBe(PARQUET_PHYSICAL.DOUBLE);
    expect(nonemptyTypes.time_to_first_token).toBe(PARQUET_PHYSICAL.DOUBLE);
    expect(emptyTypes.latency).toBe(nonemptyTypes.latency);
    expect(emptyTypes.time_to_first_token).toBe(
      nonemptyTypes.time_to_first_token,
    );
  });
});
