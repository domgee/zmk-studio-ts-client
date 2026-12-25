import { ReadableStream, TransformStream } from 'web-streams-polyfill';
import { get_encoder, get_decoder } from '../src/framing';

describe('framing', () => {
  describe('get_encoder', () => {
    it('transforms a basic byte array with SOF and EOF', async () => {
      const input = Uint8Array.from([1, 2, 3]);

      const readable: ReadableStream = ReadableStream.from([input]);

      const converted = readable.pipeThrough(
        new TransformStream(get_encoder())
      );

      let reader = converted.getReader();
      let chunks: Array<number> = [];

      try {
        while (true) {
          const { done, value } = await reader.read();
          if (done || !value) break;
          chunks = chunks.concat(Array.from(value.values()));
        }
      } finally {
        reader.releaseLock();
      }

      expect(chunks).toEqual([171, 1, 2, 3, 173]);
    });

    it('transforms a complex byte array with SOF and EOF', async () => {
      const input = Uint8Array.from([1, 171, 172, 2, 3, 171, 4, 173, 5]);

      const readable: ReadableStream = ReadableStream.from([input]);

      const converted = readable.pipeThrough(
        new TransformStream(get_encoder())
      );

      let reader = converted.getReader();
      let chunks: Array<number> = [];

      try {
        while (true) {
          const { done, value } = await reader.read();
          if (done || !value) break;
          chunks = chunks.concat(Array.from(value.values()));
        }
      } finally {
        reader.releaseLock();
      }

      expect(chunks).toEqual([
        171, 1, 172, 171, 172, 172, 2, 3, 172, 171, 4, 172, 173, 5, 173,
      ]);
    });
  });

  describe('get_decoder', () => {
    it('transforms a basic byte array containing SOF and EOF', async () => {
      const input = Uint8Array.from([171, 1, 2, 3, 173, 171, 4, 173]);

      const readable: ReadableStream = ReadableStream.from([input]);

      const converted = readable.pipeThrough(
        new TransformStream(get_decoder())
      );

      let reader = converted.getReader();
      let { done: first_done, value: first_value } = await reader.read();

      expect(first_done).toBeFalsy();
      expect(first_value).toEqual(Uint8Array.from([1, 2, 3]));

      let { done: second_done, value: second_value } = await reader.read();

      expect(second_done).toBeFalsy();
      expect(second_value).toEqual(Uint8Array.from([4]));

      let { done: third_done } = await reader.read();

      expect(third_done).toBeTruthy();
    });

    it('transforms a complex byte array with SOF and EOF', async () => {
      const input = Uint8Array.from([
        171, 1, 172, 171, 172, 172, 2, 3, 172, 171, 4, 172, 173, 5, 173,
      ]);

      const readable: ReadableStream = ReadableStream.from(input);

      const converted = readable.pipeThrough(
        new TransformStream(get_decoder())
      );

      let reader = converted.getReader();
      let { done, value } = await reader.read();

      expect(done).toBeFalsy();

      expect(value).toEqual(Uint8Array.from([1, 171, 172, 2, 3, 171, 4, 173, 5]));

      reader.releaseLock();
    });
  });

  describe('get_decoder with a cut frame', () => {
    // Carry an escaped SoF, ESC and EOF, so the cuts include the positions right after an escape byte
    const cut_frame = [171, 1, 172, 171, 172, 172, 172, 173, 2, 173];

    it.each(Array.from(cut_frame.keys()))(
      'yields only the next frame after a cut at byte %i',
      async (cut) => {
        // Send one extra SoF between the cut frame and the next one, as the firmware does
        const input = Uint8Array.from([
          ...cut_frame.slice(0, cut),
          171,
          171, 3, 172, 171, 4, 173,
        ]);

        const readable: ReadableStream = ReadableStream.from([input]);

        const converted = readable.pipeThrough(
          new TransformStream(get_decoder())
        );

        let reader = converted.getReader();
        let frames: Array<Uint8Array> = [];

        while (true) {
          const { done, value } = await reader.read();
          if (done || !value) {
            break;
          }

          frames.push(value);
        }

        expect(frames).toEqual([Uint8Array.from([3, 171, 4])]);
      }
    );
  });

  describe('get_decoder with stray bytes', () => {
    it('drops the bytes outside frames', async () => {
      // Put data, ESC and EOF bytes before the first frame, between two frames and after the last one
      const input = Uint8Array.from([
        1, 172, 173,
        171, 2, 173,
        3, 173, 172,
        171, 4, 173,
        172, 5, 173,
      ]);

      const readable: ReadableStream = ReadableStream.from([input]);

      const converted = readable.pipeThrough(
        new TransformStream(get_decoder())
      );

      let reader = converted.getReader();
      let frames: Array<Uint8Array> = [];

      while (true) {
        const { done, value } = await reader.read();
        if (done || !value) {
          break;
        }

        frames.push(value);
      }

      expect(frames).toEqual([Uint8Array.from([2]), Uint8Array.from([4])]);
    });
  });
});
