import request from 'supertest';
import { describe, expect, it, vi } from 'vitest';
import { EngineClientError } from '../src/engine/engine-protocol';
import type { EngineSupervisor } from '../src/engine/engine-supervisor';
import { createApp } from '../src/app';
import type { EnginePublicationService } from '../src/modules/transfers/engine-publication.service';
import type { EngineUploadService } from '../src/modules/transfers/engine-upload.service';
import type { TransferService } from '../src/modules/transfers/transfer.service';

describe('resumable upload status admission', () => {
  it('maps an occupied control status request to a retryable 503', async () => {
    const transferId = '123e4567-e89b-12d3-a456-426614174000';
    const fileId = '123e4567-e89b-12d3-a456-426614174001';
    const managementToken = 'A'.repeat(43);
    const readStatus = vi.fn(async () => { throw new EngineClientError('REQUEST_IN_PROGRESS', 'status operation busy'); });
    const service = {
      getResumableStatus: async (_transferId: string, _fileId: string, _token: string,
        reader: (id: string) => Promise<unknown>) => reader(transferId),
    } as unknown as EngineUploadService;
    const supervisor = { getTransferStatus: readStatus } as unknown as EngineSupervisor;
    const publication = {} as EnginePublicationService;
    const app = createApp({ transfers: { service: {} as TransferService, maxUploadBytes: 1_000_000,
      engineUpload: { enabled: true, service, publication, supervisor } } });

    const response = await request(app).get(`/api/transfers/upload/engine/${transferId}/${fileId}/status`)
      .set('Authorization', `Bearer ${managementToken}`).expect(503);
    expect(readStatus).toHaveBeenCalledWith(transferId);
    expect(response.body.errors[0].code).toBe('ENGINE_STATUS_BUSY');
  });
});
