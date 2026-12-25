import {
  call_rpc,
  create_rpc_connection,
  ErrorConditions,
  MetaError,
  Request,
  Response,
  RpcTimeoutError,
} from '../src/index';

function frame(payload: Uint8Array): Uint8Array {
  const escaped = Array.from(payload).flatMap((b) =>
    [171, 172, 173].includes(b) ? [172, b] : [b]
  );

  return Uint8Array.from([171, ...escaped, 173]);
}

function create_test_connection(
  writable: WritableStream<Uint8Array> = new WritableStream<Uint8Array>()
) {
  let device!: ReadableStreamDefaultController<Uint8Array>;
  const conn = create_rpc_connection({
    label: 'test',
    abortController: new AbortController(),
    readable: new ReadableStream<Uint8Array>({
      start(controller) {
        device = controller;
      },
    }),
    writable,
  });

  return {
    conn,
    send_bytes: (bytes: Uint8Array) => device.enqueue(bytes),
    send: (response: Response) =>
      device.enqueue(frame(Response.encode(response).finish())),
  };
}

// Copied from write-slot.json in app/tests/studio/tools of the zmk fork, whose firmware tool made the bytes
const WRITE_SLOT = {
  request: {
    requestId: 171,
    settings: {
      writeSlot: {
        feature: 'FEATURE_COMBOS',
        slot: 31,
        combo: {
          keyPositions: [0, 1, 59],
          binding: { behaviorId: 44203, param1: 458756, param2: 173 },
          layerMask: 172,
          windowMs: 50,
          idleMs: 173,
          releaseOnLastKey: true,
          enabled: true,
        },
      },
    },
  },
  payload:
    '08ab01aa06261a240802101f1a1e0a0300013b120b08d6b2051084801c18ad0118ac01203228ad0130013801',
  frame:
    'ab08acab01aa06261a240802101f1a1e0a0300013b120b08d6b2051084801c18acad0118acac01203228acad0130013801ad',
};

describe('call_rpc', () => {
  it('throws the meta error before it checks the request ID', async () => {
    const { conn, send } = create_test_connection();
    send({
      requestResponse: {
        requestId: 7,
        meta: { simpleError: ErrorConditions.UNLOCK_REQUIRED },
      },
    });

    const call = call_rpc(conn, { core: { getLockState: true } });

    await expect(call).rejects.toEqual(
      new MetaError(ErrorConditions.UNLOCK_REQUIRED)
    );
  });

  it('throws a MetaError for RPC_NOT_FOUND answered with ID 0', async () => {
    const { conn, send } = create_test_connection();
    conn.current_request = 3;
    send({
      requestResponse: {
        requestId: 0,
        meta: { simpleError: ErrorConditions.RPC_NOT_FOUND },
      },
    });

    const call = call_rpc(conn, { core: { getLockState: true } });

    await expect(call).rejects.toBeInstanceOf(MetaError);
    await expect(call).rejects.toMatchObject({
      condition: ErrorConditions.RPC_NOT_FOUND,
    });
  });

  it('throws the GENERIC error although its value is 0', async () => {
    const { conn, send } = create_test_connection();
    send({
      requestResponse: {
        requestId: 0,
        meta: { simpleError: ErrorConditions.GENERIC },
      },
    });

    const call = call_rpc(conn, { core: { getLockState: true } });

    await expect(call).rejects.toEqual(new MetaError(ErrorConditions.GENERIC));
  });

  it('rejects after the timeout and frees the next call', async () => {
    const { conn, send } = create_test_connection();

    const unanswered = call_rpc(
      conn,
      { core: { getLockState: true } },
      { timeoutMs: 20 }
    );
    await expect(unanswered).rejects.toBeInstanceOf(RpcTimeoutError);

    const next = call_rpc(conn, { core: { getLockState: true } });
    send({ requestResponse: { requestId: 1 } });

    await expect(next).resolves.toEqual({ requestId: 1 });
  });

  it('rejects after the timeout when the write never finishes', async () => {
    const { conn } = create_test_connection(
      new WritableStream<Uint8Array>({
        write: () => new Promise<void>(() => {}),
      })
    );

    // Call several times, since the stream buffers absorb the first writes
    for (let i = 0; i < 10; i++) {
      const call = call_rpc(
        conn,
        { core: { getLockState: true } },
        { timeoutMs: 20 }
      );

      await expect(call).rejects.toBeInstanceOf(RpcTimeoutError);
    }
  });

  it('leaves the writer unlocked when the reader is already taken', async () => {
    const { conn } = create_test_connection();
    conn.request_response_readable.getReader();

    const call = call_rpc(conn, { core: { getLockState: true } });

    await expect(call).rejects.toThrow('ReadableStream is locked');
    expect(conn.request_writable.locked).toBe(false);
  });

  it('sends the bytes the firmware expects for a write_slot request', async () => {
    const sent: number[] = [];
    const { conn, send } = create_test_connection(
      new WritableStream<Uint8Array>({
        write: (bytes) => {
          sent.push(...bytes);

          // Answer after the end byte, which the encoder writes on its own
          if (bytes.length === 1 && bytes[0] === 173) {
            send({ requestResponse: { requestId, settings: { writeSlot: 0 } } });
          }
        },
      })
    );
    const { requestId, ...request } = Request.fromJSON(WRITE_SLOT.request);
    conn.current_request = requestId;

    await call_rpc(conn, request);

    expect(
      Buffer.from(Request.encode({ requestId, ...request }).finish()).toString('hex')
    ).toBe(WRITE_SLOT.payload);
    expect(Buffer.from(sent).toString('hex')).toBe(WRITE_SLOT.frame);
  });
});

describe('create_rpc_connection', () => {
  it('drops a frame that does not decode and keeps the stream alive', async () => {
    const { conn, send, send_bytes } = create_test_connection();
    // Announce a length delimited field of 5 bytes and end the frame before them
    send_bytes(frame(Uint8Array.from([10, 5])));
    send({ requestResponse: { requestId: 0 } });

    const response = await call_rpc(conn, { core: { getLockState: true } });

    expect(response).toEqual({ requestId: 0 });
  });
});
