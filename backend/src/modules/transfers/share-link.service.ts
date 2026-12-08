import { AppError } from '../../utils/app-error';
import type { PublicShareFile, ShareLinkRecord, ShareLinkRepository } from './share-link.repository';
import { generateOpaqueToken, hashOpaqueToken, isOpaqueToken, verifyOpaqueTokenHash } from './token';

export interface CreatedShareLink extends ShareLinkRecord {
  readonly url: string;
}

export class ShareLinkService {
  constructor(
    private readonly repository: ShareLinkRepository,
    private readonly frontendBaseUrl: string,
    private readonly tokenFactory: () => string = generateOpaqueToken
  ) {}

  async create(transferId: string, managementToken: string): Promise<CreatedShareLink> {
    await this.authorize(transferId, managementToken);
    const shareToken = this.tokenFactory();
    const record = await this.repository.createShareLink(transferId, hashOpaqueToken(shareToken));
    const url = new URL(`/share/${shareToken}`, this.frontendBaseUrl).toString();
    return { ...record, url };
  }

  async inspect(transferId: string, managementToken: string): Promise<readonly ShareLinkRecord[]> {
    await this.authorize(transferId, managementToken);
    return this.repository.listShareLinks(transferId);
  }

  async revoke(
    transferId: string,
    shareLinkId: string,
    managementToken: string
  ): Promise<ShareLinkRecord> {
    await this.authorize(transferId, managementToken);
    const record = await this.repository.revokeShareLink(transferId, shareLinkId);
    if (!record) throw new AppError('Share link not found', 404, 'SHARE_LINK_NOT_FOUND');
    return record;
  }

  async findPublicShare(token: string): Promise<PublicShareFile> {
    if (!isOpaqueToken(token)) throw new AppError('Share link is unavailable', 404, 'SHARE_UNAVAILABLE');
    const record = await this.repository.findPublicShare(hashOpaqueToken(token));
    if (!record) throw new AppError('Share link is unavailable', 404, 'SHARE_UNAVAILABLE');
    return record;
  }

  private async authorize(transferId: string, managementToken: string): Promise<void> {
    if (!isOpaqueToken(managementToken)) {
      throw new AppError('Transfer or management capability not found', 404, 'TRANSFER_UNAVAILABLE');
    }
    const storedHash = await this.repository.getManagementTokenHash(transferId);
    if (!verifyOpaqueTokenHash(storedHash, managementToken)) {
      throw new AppError('Transfer or management capability not found', 404, 'TRANSFER_UNAVAILABLE');
    }
  }
}
