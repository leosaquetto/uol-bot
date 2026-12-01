import { fetchLatestWaWebVersion } from '@whiskeysockets/baileys';

const TTL_MS = 6 * 3600 * 1000;
const TIMEOUT_MS = 10000;

// O Baileys fixa uma versão do WhatsApp Web ao ser publicado; quando ela vence, o WhatsApp
// recusa a conexão com 405 antes de qualquer QR (01/12/2026). Aqui a versão atual é lida do
// próprio WhatsApp Web, com prazo. Falha na leitura usa a última lida e, sem nenhuma, a do pacote.
export function createWaVersion({ fetchVersion = fetchLatestWaWebVersion, logger = console,
  ttlMs = TTL_MS, timeoutMs = TIMEOUT_MS, now = Date.now } = {}) {
  let version, readAt;
  return {
    async resolve() {
      if (readAt !== undefined && now() - readAt < ttlMs) return version;
      let timer;
      const abort = new AbortController();
      try {
        const deadline = new Promise((_, reject) => {
          timer = setTimeout(() => { abort.abort(); reject(new Error('wa_version_timeout')); }, timeoutMs);
          timer.unref();
        });
        // O Baileys não lança em caso de falha: devolve a versão do pacote com isLatest false.
        const result = await Promise.race([fetchVersion({ signal: abort.signal }), deadline]);
        if (result?.isLatest !== true || !Array.isArray(result.version)) throw new Error('wa_version_unavailable');
        version = result.version; readAt = now();
        logger.log(JSON.stringify({ event: 'whatsapp_version', version: version.join('.') }));
      } catch {
        logger.log(JSON.stringify({ event: 'whatsapp_version_failed', fallback: version ? 'cached' : 'bundled' }));
      } finally { clearTimeout(timer); }
      return version;
    },
    // Recusada pelo WhatsApp: a próxima tentativa lê de novo, sem descartar a reserva.
    invalidate() { readAt = undefined; },
  };
}
