import { Request, Response, RequestResponse, Notification } from './studio';

import { get_encoder, get_decoder } from './framing';
import { RpcTransport } from './transport';

import { Mutex } from 'async-mutex';
import { ErrorConditions } from './meta';
export { Request, RequestResponse, Response, Notification, ErrorConditions };

export interface RpcConnection {
  label: string;
  request_response_readable: ReadableStream<RequestResponse>;
  request_writable: WritableStream<Request>;
  notification_readable: ReadableStream<Notification>;
  current_request: number;
}

export interface CreateRpcConnectionOpts {
  signal?: AbortSignal;
}

export function create_rpc_connection(transport: RpcTransport, opts?: CreateRpcConnectionOpts): RpcConnection {
  let { writable: request_writable, readable: byte_readable } =
    new TransformStream<Request, Uint8Array>({
      transform(chunk, controller) {
        let bytes = Request.encode(chunk).finish();
        controller.enqueue(bytes);
      },
    });

  let reqPipelineClosed = byte_readable
    .pipeThrough(new TransformStream(get_encoder()), { signal: opts?.signal })
    .pipeTo(transport.writable, { signal: opts?.signal });

  reqPipelineClosed.catch((r) => {console.log("Closed error", r); return r}).then(async (reason: any) => {
    await byte_readable.cancel();
    transport.abortController.abort(reason);
  });

  let response_readable = transport.readable
    .pipeThrough(new TransformStream(get_decoder()), { signal: opts?.signal })
    .pipeThrough(
      new TransformStream({
        transform(chunk, controller) {
          let response: Response;

          try {
            response = Response.decode(chunk);
          } catch (e) {
            // Drop only this frame so the stream stays alive
            console.warn("Failed to decode a frame", e);
            return;
          }

          controller.enqueue(response);
        },
      }),
      { signal: opts?.signal }
    );

  let [a, b] = response_readable.tee();

  let request_response_readable = a.pipeThrough(
    new TransformStream({
      transform(chunk, controller) {
        if (chunk.requestResponse) {
          controller.enqueue(chunk.requestResponse);
        }
      },
    }),
    { signal: opts?.signal }
  );

  let notification_readable = b.pipeThrough(
    new TransformStream({
      transform(chunk, controller) {
        if (chunk.notification) {
          controller.enqueue(chunk.notification);
        }
      },
    }),
    { signal: opts?.signal }
  );

  return {
    label: transport.label,
    request_response_readable,
    request_writable,
    notification_readable,
    current_request: 0,
  };
}

const rpcMutex = new Mutex();

const DEFAULT_TIMEOUT_MS = 10000;

export class NoResponseError extends Error {
  constructor() {
    super("No RPC response received");
    Object.setPrototypeOf(this, NoResponseError.prototype);
  }
}

export class MetaError extends Error {
  readonly condition: ErrorConditions;

  constructor(condition: ErrorConditions) {
    super("Meta error: " + condition);
    this.condition = condition;
    Object.setPrototypeOf(this, MetaError.prototype);
  }
}

/**
 * The request got no answer in time. Close the connection, since a late answer would be read by the next request.
 */
export class RpcTimeoutError extends Error {
  constructor(timeoutMs: number) {
    super("No RPC response within " + timeoutMs + " ms");
    Object.setPrototypeOf(this, RpcTimeoutError.prototype);
  }
}

export interface CallRpcOpts {
  timeoutMs?: number;
}

// Keep the original error, since older WebKit throws when a lock is released while a read is pending
function release_lock(holder: { releaseLock(): void } | undefined) {
  try {
    holder?.releaseLock();
  } catch (e) {
    console.warn("Failed to release a stream lock", e);
  }
}

export async function call_rpc(
  conn: RpcConnection,
  req: Omit<Request, 'requestId'>,
  { timeoutMs = DEFAULT_TIMEOUT_MS }: CallRpcOpts = {}
): Promise<RequestResponse> {
  return await rpcMutex.runExclusive(async () => {
    let request: Request = { ...req, requestId: conn.current_request++ };

    let timer!: ReturnType<typeof setTimeout>;
    let timeout = new Promise<never>((_, reject) => {
      timer = setTimeout(() => reject(new RpcTimeoutError(timeoutMs)), timeoutMs);
    });

    let writer: WritableStreamDefaultWriter<Request> | undefined;
    let reader: ReadableStreamDefaultReader<RequestResponse> | undefined;

    let exchange = async () => {
      await writer!.write(request);
      return await reader!.read();
    };

    try {
      writer = conn.request_writable.getWriter();
      reader = conn.request_response_readable.getReader();

      // Cover the write too, since a stalled transport never finishes it
      let { done, value } = await Promise.race([exchange(), timeout]);

      if (done || !value) {
        throw 'No response';
      }

      // Read the meta error first, since an unknown request can be answered with another request ID
      if (value.meta?.noResponse) {
        throw new NoResponseError();
      } else if (value.meta?.simpleError !== undefined) {
        throw new MetaError(value.meta.simpleError);
      }

      if (value.requestId != request.requestId) {
        throw 'Mismatch request IDs';
      }

      return value;
    } finally {
      clearTimeout(timer);
      release_lock(writer);
      release_lock(reader);
    }
  });
}
