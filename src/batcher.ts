/**
 * Gathers items arriving from concurrent handlers into a batch and hands the
 * batch to ONE call. Each `submit` resolves with its item's result when its
 * batch finishes, so the caller is still an item with its own retry and
 * failure — what changes is that the database sees one write per batch.
 *
 * The batch goes out when it fills (`maxSize`) or when the oldest has waited
 * `windowMs`. One batch at a time: what arrives during the write forms the
 * next one, which goes out as soon as it finishes — those have already waited.
 */
export interface MicroBatcher<I, O> {
  submit(item: I): Promise<O>;
}

interface Waiting<I, O> {
  item: I;
  resolve: (value: O) => void;
  reject: (error: Error) => void;
}

export function createMicroBatcher<I, O>(opts: {
  maxSize: number;
  windowMs: number;
  flush: (items: Array<I>) => Promise<Array<O>>;
}): MicroBatcher<I, O> {
  let waiting: Array<Waiting<I, O>> = [];
  let timer: NodeJS.Timeout | null = null;
  let flushing = false;

  const run = async (): Promise<void> => {
    if (timer) {
      clearTimeout(timer);
      timer = null;
    }
    if (flushing || waiting.length === 0) {
      return;
    }
    flushing = true;
    const batch = waiting.slice(0, opts.maxSize);
    waiting = waiting.slice(opts.maxSize);
    try {
      const results = await opts.flush(batch.map((entry) => entry.item));
      if (results.length !== batch.length) {
        throw new Error(`Batch flush returned ${results.length} results for ${batch.length} items`);
      }
      batch.forEach((entry, index) => entry.resolve(results[index]));
    } catch (error) {
      const failure = error instanceof Error ? error : new Error("Batch flush failed");
      for (const entry of batch) {
        entry.reject(failure);
      }
    } finally {
      flushing = false;
    }
    if (waiting.length > 0) {
      void run();
    }
  };

  const schedule = (): void => {
    if (flushing) {
      return;
    }
    if (waiting.length >= opts.maxSize) {
      void run();
      return;
    }
    timer ??= setTimeout(() => void run(), opts.windowMs);
  };

  return {
    submit(item) {
      return new Promise<O>((resolve, reject) => {
        waiting.push({ item, resolve, reject });
        schedule();
      });
    },
  };
}
