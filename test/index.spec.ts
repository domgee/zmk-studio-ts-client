import {
  call_rpc,
  create_rpc_connection,
  ErrorConditions,
  MetaError,
  Response,
  RpcTimeoutError,
} from '../src/index';

function frame(payload: Uint8Array): Uint8Array {
  const escaped = Array.from(payload).flatMap((b) =>
    [171, 172, 173].includes(b) ? [172, b] : [b]
  );

  return Uint8Array.from([171, ...escaped, 173]);
}

function create_test_connection() {
  let device!: ReadableStreamDefaultController<Uint8Array>;
  const conn = create_rpc_connection({
    label: 'test',
    abortController: new AbortController(),
    readable: new ReadableStream<Uint8Array>({
      start(controller) {
        device = controller;
      },
    }),
    writable: new WritableStream<Uint8Array>(),
  });

  return {
    conn,
    send_bytes: (bytes: Uint8Array) => device.enqueue(bytes),
    send: (response: Response) =>
      device.enqueue(frame(Response.encode(response).finish())),
  };
}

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
