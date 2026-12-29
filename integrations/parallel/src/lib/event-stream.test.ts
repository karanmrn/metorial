import assert from 'node:assert/strict';
import { describe, it } from 'node:test';
import { readParallelEventStream } from './event-stream';

const first = 'data: {"type":"task_group_status","event_id":"first"}';
const second = 'data: {"type":"task_group_status","event_id":"second"}';

function read(...chunks: string[]) {
  const body = new ReadableStream<Uint8Array>({
    start(controller) {
      for (const chunk of chunks) controller.enqueue(new TextEncoder().encode(chunk));
      controller.close();
    }
  });
  const ids: string[] = [];
  return readParallelEventStream(
    new Response(body),
    null,
    (_, value) => {
      const { event_id: cursor } = value as { event_id: string };
      ids.push(cursor);
      return { cursor };
    },
    'Task Group'
  ).then(batch => ({ ids, lastEventId: batch.lastEventId }));
}

describe('Parallel Task Group event boundaries', () => {
  for (const separator of [
    '\n\n',
    '\r\n\r\n',
    '\r\r',
    '\n\r',
    '\r\n\r',
    '\r\r\n',
    '\n\r\n',
    '\r\n\n'
  ]) {
    it(`separates events across ${JSON.stringify(separator)}`, async () => {
      for (let cut = 0; cut <= separator.length; cut++) {
        const batch = await read(
          first + separator.slice(0, cut),
          `${separator.slice(cut) + second}\n\n`
        );
        assert.deepEqual(batch, { ids: ['first', 'second'], lastEventId: 'second' });
      }
    });
  }

  it('counts CRLF across chunks as one line ending, not a blank line', async () => {
    await assert.rejects(read(`${first}\r`, '\n'), /interrupted/);
  });
});
