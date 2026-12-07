export class AppError extends Error {
  readonly errors: readonly { readonly field?: string; readonly code?: string; readonly message?: string }[];

  constructor(
    message: string,
    readonly statusCode = 500,
    readonly code = 'INTERNAL_SERVER_ERROR',
    readonly safeToExpose = statusCode < 500,
    errors: readonly { readonly field?: string; readonly code?: string; readonly message?: string }[] = []
  ) {
    super(message);
    this.name = 'AppError';
    this.errors = errors;
  }
}
