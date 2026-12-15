import type { ChatCompletionChunk, ChatCompletionResponse, ChatMessage } from '@freellmapi/shared/types.js';
import { providerHttpError, type CompletionOptions, type KeyValidationResult } from './base.js';
import { OpenAICompatProvider } from './openai-compat.js';
import type { QuotaObservationContext } from '../services/provider-quota.js';
import { isAnonymousCredential } from '../lib/credential.js';

export const BLOCKRUN_BASE_URL = 'https://api.blockrun.ai/v1';
export const BLOCKRUN_PUBLIC_BASE_URL = 'https://blockrun.ai/api/v1';

// Only models confirmed both in the signed local catalog and the public
// zero-priced catalog may use BlockRun's anonymous gateway.
export const BLOCKRUN_ANONYMOUS_MODELS = new Set([
  'nvidia/nemotron-3-nano-omni-30b-a3b-reasoning',
]);

function assertAnonymousModel(apiKey: string, modelId: string): void {
  if (isAnonymousCredential(apiKey) && !BLOCKRUN_ANONYMOUS_MODELS.has(modelId)) {
    throw Object.assign(new Error(`BlockRun model is not approved for anonymous access: ${modelId}`), {
      status: 400,
    });
  }
}

function checkModel(requested: string, returned: unknown): void {
  // Free capacity can silently substitute a different model with HTTP 200.
  // Reject before returning/yielding so the router can try another route.
  if (returned !== requested) {
    throw Object.assign(new Error('BlockRun returned a different or missing model identity'), { status: 502 });
  }
}

/** API-key gateway, NOT the separate wallet/x402 endpoint. Only tested $0
 * routes enter the signed catalog; the public roster also includes paid IDs. */
export class BlockRunProvider extends OpenAICompatProvider {
  constructor() {
    super({ platform: 'blockrun', name: 'BlockRun', baseUrl: BLOCKRUN_BASE_URL,
      validateUrl: `${BLOCKRUN_BASE_URL}/account`, keyless: true });
  }

  override getApiBaseUrl(apiKey?: string): string {
    return isAnonymousCredential(apiKey) ? BLOCKRUN_PUBLIC_BASE_URL : BLOCKRUN_BASE_URL;
  }

  protected override requestBaseUrl(apiKey: string): string {
    return this.getApiBaseUrl(apiKey)!;
  }

  override async validateKey(apiKey: string, quotaContext?: QuotaObservationContext): Promise<KeyValidationResult> {
    if (!isAnonymousCredential(apiKey)) {
      return super.validateKey(apiKey, quotaContext);
    }

    const response = await this.fetchCatalogEndpoint(
      `${BLOCKRUN_PUBLIC_BASE_URL}/models`, apiKey, quotaContext
    );
    if (!response.ok) return this.validationResult(response);

    const body = await response.text();
    try {
      const parsed = JSON.parse(body);
      if (!Array.isArray(parsed.data)) throw new Error('Missing models array');
    } catch {
      throw providerHttpError(response, 'BlockRun public /models did not return a valid model catalog');
    }
    return true;
  }

  protected override async validationResult(response: Response): Promise<KeyValidationResult> {
    if (!response.ok && ![401, 403].includes(response.status)) {
      throw providerHttpError(response, 'BlockRun key validation is temporarily inconclusive');
    }
    return super.validationResult(response);
  }

  override async chatCompletion(apiKey: string, messages: ChatMessage[], modelId: string,
    options?: CompletionOptions, quotaContext?: QuotaObservationContext): Promise<ChatCompletionResponse> {
    assertAnonymousModel(apiKey, modelId);
    const response = await super.chatCompletion(apiKey, messages, modelId, options, quotaContext);
    checkModel(modelId, response.model);
    return response;
  }

  override async *streamChatCompletion(apiKey: string, messages: ChatMessage[], modelId: string,
    options?: CompletionOptions, quotaContext?: QuotaObservationContext): AsyncGenerator<ChatCompletionChunk> {
    assertAnonymousModel(apiKey, modelId);
    for await (const chunk of super.streamChatCompletion(apiKey, messages, modelId, options, quotaContext)) {
      checkModel(modelId, chunk.model);
      yield chunk;
    }
  }
}
