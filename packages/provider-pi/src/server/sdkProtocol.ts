/** Records cross the worker boundary as JSON text so both transports deliver identical shapes. */
export const PI_SDK_WORKER_SHUTDOWN = "__t3_shutdown";
export const PI_SDK_WORKER_FATAL = "__t3_fatal";

export interface PiSdkWorkerData {
  readonly args: ReadonlyArray<string>;
  readonly cwd: string;
}
