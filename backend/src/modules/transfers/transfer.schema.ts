import { z } from 'zod';

export const uploadFileFieldSchema = z.literal('file');

export const uploadFilenameSchema = z.string()
  .refine((filename) => filename.trim().length > 0, 'Filename must not be empty')
  .refine((filename) => Array.from(filename).length <= 255, 'Filename must be at most 255 characters')
  .refine((filename) => filename !== '.' && filename !== '..', 'Filename is invalid')
  .refine((filename) => !/[\\/\u0000-\u001f\u007f]/u.test(filename), 'Filename must not contain path separators or control characters');

export type UploadFileField = z.infer<typeof uploadFileFieldSchema>;
