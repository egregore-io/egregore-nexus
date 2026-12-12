import { MAX_TCP_TUNNEL_CHUNK_BYTES, TCP_WRITE_WINDOW } from "./tunnelProtocol";

// One suspended Duplex write, never a second queue. Other multiplexed
// streams, control frames and the reverse direction can keep flowing.
export class TcpWriteWindow {
  private sent = 0;
  private confirmed = 0;
  private resume?: () => void;
  private release?: () => void;
  private deadline?: ReturnType<typeof setTimeout>;
  private retry?: ReturnType<typeof setTimeout>;

  constructor(
    private readonly send: (data: Buffer) => void,
    private readonly writable: () => boolean,
    private readonly stalled: () => void,
  ) {}

  write(data: Buffer, done: () => void) {
    let offset = 0;
    const pump = () => {
      while (offset < data.length) {
        const credit = TCP_WRITE_WINDOW - (this.sent - this.confirmed);
        if (!credit || !this.writable()) {
          this.resume = pump;
          this.release = done;
          this.deadline ??= setTimeout(() => this.stalled(), 30_000);
          this.deadline.unref();
          if (credit) {
            this.retry = setTimeout(pump, 20);
            this.retry.unref();
          }
          return;
        }
        const size = Math.min(credit, data.length - offset, MAX_TCP_TUNNEL_CHUNK_BYTES);
        this.sent += size;
        this.send(data.subarray(offset, offset + size));
        offset += size;
      }
      this.clear();
      done();
    };
    pump();
  }

  acknowledge(through: number) {
    // Duplicate, backward, fractional and over-credit ACKs release nothing.
    if (!Number.isSafeInteger(through) || through <= this.confirmed || through > this.sent) return;
    this.confirmed = through;
    const resume = this.resume;
    this.clear();
    resume?.();
  }

  // The owner marks its Duplex ended first, so releasing a suspended write
  // can flush outstanding callbacks without sending any more frames.
  cancel() {
    const release = this.release;
    this.clear();
    release?.();
  }

  private clear() {
    this.release = undefined;
    this.resume = undefined;
    clearTimeout(this.retry);
    clearTimeout(this.deadline);
    this.deadline = this.retry = undefined;
  }
}
