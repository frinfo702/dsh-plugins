/** Error type shared by the broker, tools, and CLI. */
export class ParallelWorkError extends Error {
  /**
   * @param {string} message - Human-readable failure.
   * @param {string} [code] - Stable machine-readable error code.
   */
  constructor(message, code = 'PARALLEL_WORK_ERROR') {
    super(message)
    this.name = 'ParallelWorkError'
    this.code = code
  }
}
