# UOL Telegram Cloudflare Worker

Monitor remoto do Clube UOL que substitui a coleta do Mac e o envio automático
do GitHub Actions. O Worker consulta a API completa e a listagem pública de
ingressos a cada 30 segundos, persistindo a decisão antes de qualquer chamada
externa. O mesmo alarme preserva o polling de 30 segundos e agrega a manutenção
a cada 60 segundos, evitando cobrar simultaneamente um coordenador separado.

Este documento descreve o contrato do código neste checkout. Ele só passa a
descrever produção depois de publicação deliberada e `postdeploy:check`; teste
local verde, commit ou push isoladamente não são recibo de ativação.

A operação é totalmente headless: não depende de dashboard nem de ação manual
para descobrir, enviar ou editar ofertas. As rotas autenticadas de diagnóstico
e o snapshot do Worker são opcionais, usados apenas para prova e recuperação.

O Worker antigo do Discord permanece no repositório como rollback. O coletor
falha fechado: ausente ou diferente de `COLLECTOR_ENABLED=true`, não publica nem
agenda coleta. Estado de produção exige verificação própria.

## Fluxo

1. um Durable Object Alarm inicia o ciclo a cada 30 segundos;
2. a API completa e a listagem pública exclusiva de ingressos são consultadas
   em paralelo, sem cache; HTML geral e manutenção do webhook não competem com
   essas fontes críticas;
3. o baseline impede o envio das ofertas existentes durante a implantação;
4. aliases, validade e deduplicação são decididos e persistidos no SQLite antes
   de qualquer envio;
5. novidades de qualquer fonte crítica entram imediatamente no outbox durável;
   o canal principal tenta a melhor foto disponível e aguarda no máximo 60
   segundos, sem depender de preview ou confirmação do HTML geral;
6. em rajadas, o alarme crítico conclui primeiro Telegram principal e canal 2
   com concorrência limitada; depois agenda Discord em tarefa protegida, com URL
   pura, validade, parceiro, categoria e resumo quando disponíveis, sem segurar
   a próxima descoberta;
7. o HTML geral é reconciliado na manutenção, ou antecipado se as fontes
   críticas falharem; junto da listagem de ingressos, ele permanece autoridade
   de esgotamento/reabertura, nunca confirmação prévia para publicar;
8. se nenhuma foto funcionar em 60 segundos, o canal principal recebe texto sem
   preview; uma foto obtida depois converte a mesma mensagem em foto + legenda;
9. campanhas elegíveis de ingressos são copiadas com `copyMessage` ao canal 2;
10. o webhook do Telegram associa a cópia automática no grupo vinculado,
    reconcilia automaticamente um envio principal de resultado incerto e
    publica a descrição completa como comentário;
11. cada destino possui tentativa, backoff, in-flight, resultado incerto e
    confirmação independentes;
12. ofertas recentes ausentes no HTML saudável são confirmadas como esgotadas;
    se reaparecerem no HTML, as mensagens voltam ao estado disponível sem perder
    entregas secundárias que já estavam pendentes; mensagem apagada encerra a
    edição de esgotamento e gera nova publicação somente quando a oferta volta.
13. um watchdog externo consulta apenas `livez`/`readyz`, enquanto o próprio
    Worker mantém ledger de eventos, SLO de fila, backpressure de cota e canário
    do contrato da API; tudo isso permanece invisível nos canais de ofertas.

## Regras

- **Canal principal:** toda oferta nova elegível.
- **Canal 2:** toda campanha em `/campanhasdeingresso/`, incluindo teatro,
  stand-up e esporte.
- **Esgotamento:** ingressos usam duas sondas rápidas da URL da própria oferta,
  com cinco segundos entre confirmações; as demais ofertas continuam exigindo
  ausência em pelo menos duas verificações HTML e 15 minutos. Tudo é limitado às
  ofertas decididas nos últimos três dias. A publicação principal, as cópias do
  canal exclusivo e o Discord são editados idempotentemente. Falha de edição
  entra em backoff; não cria aviso substituto sujeito a duplicata.
- **Enriquecimento:** a API já entrega título, validade, descrição, imagem e
  link. Nada abre HTML de detalhe ou Browser Rendering antes/depois do envio.
- **Imagem:** o canal principal tenta `file_id`, URL e upload até o prazo absoluto
  de 60 segundos. Novas mutações param 38 segundos antes para reservar timeout
  e reconciliação de resultado incerto. Depois envia texto sem preview. Foto tardia usa
  `editMessageMedia` e conserva o mesmo `message_id`, com foto + legenda.
  Para ingressos, o proxy já criado pelo Discord é reutilizado antes do upload.
  `DISCORD_IMAGE_CACHE_WEBHOOK_URL` publica as ofertas comuns em um segundo canal
  Discord como `Clube UOL` e fornece o mesmo proxy de foto. Para ingressos, o
  principal e o Canal 2 são concluídos no mesmo ciclo rápido: o segundo usa
  `copyMessage` logo após a confirmação do primeiro, sem aguardar manutenção.
- **Discussão:** a publicação principal continua compacta e o texto completo é
  respondido no grupo vinculado `LeoUOL Chat`; chunks confirmados não são
  repetidos em um retry parcial.
- **Alertas operacionais:** exclusivamente na ponte ntfy próprio → saquettoOS
  (desde 17/11/2026), com o mesmo envelope JSON (`id`, `source`, `title`, `body`,
  `route`) do `claude-notify` e do monitor de readiness da gcp-box. Servidor e
  token ficam nos secrets `OPS_NTFY_SERVER`/`OPS_NTFY_TOKEN` (exigidos no deploy;
  enviados pelo `UOL_RELEASE_SECRETS_FILE`), tópico em `OPS_NTFY_TOPIC`. Só é
  aceito o recibo ntfy do próprio tópico; 2xx sem recibo fica incerto. Sem a
  ponte configurada nada é reservado. Com `OPS_NTFY_SKIP_CRITICAL=true`
  (produção) incidentes críticos não são enviados daqui: eles deixam o readiness
  vermelho e o monitor da gcp-box já avisa a abertura e a recuperação. A troca de
  transporte aposenta uma vez a fila antiga (`transport_retired`) e os episódios
  abertos, sem rajada de avisos velhos. `POST /ops-notify-test` (admin) manda um
  aviso de teste sem tocar na fila. O tópico público antigo
  `ntfy.sh (tópico antigo, desativado)` estourava tempo a partir do Cloudflare e não chega ao
  saquettoOS. Sem fallback Telegram/Discord. Abertura e
  recuperação têm eventos duráveis separados; situação inalterada fica silenciosa.
  Até 20 tentativas em 24 horas, cinco reservadas para críticos/recuperações,
  três por evento. Rejeição explícita 429/5xx usa backoff mínimo de um/cinco
  minutos e `Retry-After`; timeout/crash fica incerto, sem retry cego. A rotina
  operacional tem cadência de cinco minutos. O supervisor Oracle conserva seu
  próprio orçamento de 20. Mensagens têm somente tipo e severidade; HTTP aceito
  não comprova leitura. Incidentes ativos anteriores à publicação não são
  reenviados para o novo destino; seus registros permanecem visíveis. A capacidade
  de 128 conta somente pendentes/reservados; terminais preservam a identidade por
  sete dias sem ocupar essa reserva. Diagnóstico autenticado distingue motivos
  enumerados e HTTP; registros antigos sem motivo continuam desconhecidos.
  O request usa `redirect: manual`: workerd rejeita `error` antes de qualquer
  POST. Respostas 3xx são rejeições permanentes, sem encaminhamento do conteúdo.
  Validação local, invocação, rejeição assíncrona e resposta inválida têm motivos
  separados; os resultados incertos antigos permanecem preservados.
  Oscilações próximas mantêm o mesmo episódio. Recuperação exige sucesso
  afirmativo fresco, duas observações distintas e cinco minutos estáveis;
  ausência de sinal ou leitura antiga não basta. Estado persiste após reinício,
  e lacuna superior a dez minutos reinicia a janela. Primeira falha crítica e
  escalada de warning para critical continuam imediatas, uma vez por episódio.
- **Discord:** ingressos no canal original e ofertas comuns no segundo webhook,
  ambos com embed, thumbnail e edição automática de esgotamento/reabertura.
- **Identidade:** combina slug canônico, variantes históricas e
  `parceiro + código interno da oferta`; alterações de acentuação no endereço
  não criam uma oferta nova.
- **Canonicalização:** corrige percent-encoding, mojibake, acentos perdidos,
  variantes `de`, `João`, `até`, `pós`, `seleção`, `graduação` e correções
  conhecidas do consumidor legado.
- **Reenvio:** conteúdo estrito/solto persiste no estado e a combinação
  título + validade bloqueia reenvio recente por sete dias.
- **Validade:** ofertas expiradas e inícios antigos sem data final são
  descartados conforme a janela de 36 horas.
- **Retenção:** limpeza automática diária; ofertas terminais e ausentes há mais
  de 30 dias são removidas, mantendo no máximo 300 registros terminais. Cards
  ainda visíveis e entregas pendentes nunca entram nessa limpeza. Eventos,
  falhas, recuperações e amostras saudáveis a cada 15 minutos formam um histórico
  de até 240 execuções.
- **Retries/outbox:** principal, canal 2, Discord e comentários possuem estado
  independente, backoff exponencial com jitter, respeito a `retry_after`,
  in-flight persistido, dead letter e reprocessamento administrativo. Timeout ou
  resposta aceita sem recibo fica `unknown`, inclusive no principal: tempo
  decorrido não libera outra publicação. O forward automático pode confirmar
  o envio; sem recibo, exige reconciliação ou resolução explícita. Incidentes
  terminais continuam visíveis, mas não suspendem os secundários de outras
  ofertas. A prioridade principal usa trabalho elegível e sua própria idade,
  respeitando backoff, configuração, tentativas e geração. A ordenação antes do
  limite usa os destinos admitidos pelo orçamento: principal sob pressão crítica,
  e exceções explícitas de prioridade/recência sob reserva de quota.
  A fila WhatsApp, com nome legado Beeper, aceita somente campanhas de ingresso
  e confirma URL/token/rota no endpoint autenticado do gateway antes do lote.
  No transporte Baileys do Oracle, `server_ack` indica aceite pelo servidor
  WhatsApp; `recipient_receipt` ou `participant_receipt` confirma recebimento,
  sem provar que todos os participantes do grupo receberam. Enfileirar não é
  entregar. `BEEPER_DESTINATION_KEY` identifica o destino e participa da
  idempotência; não é a identidade do remetente e deve permanecer na troca de
  conta. Essa troca usa a sessão compartilhada do
  [Saquetto Drops](../../services/saquetto-drops/README.md#replacing-the-whatsapp-sender),
  sem alterar URL/token do gateway nem os destinos do Worker.
  `BEEPER_DELIVERY_OFFER_IDS` é uma allowlist temporária de recuperação e deve
  ficar ausente na operação normal.
  As exclusões fixas de links em `src/beeper.js` valem para ofertas e Stories:
  `teatro-tuca`, `morumbi-park-sp`, `ecovilla`, `teatro-liberdade`,
  `teatro-multiplan`, `teatro-das-artes`, `museu-da-imaginacao-sp`,
  `teatro-vanucci-rj`, `teatro-riachuelo-rj`, `teatro-claro-sp`,
  `teatro-youtube-sp`, `teatro-uol-sp` e `teatro-totalenergies`, sem distinguir maiúsculas.
  Elas pulam somente o WhatsApp, inclusive nas pendências anteriores, sem
  consumir tentativas. Stories registram `skipped` / `whatsapp_link_excluded`;
  os demais destinos seguem e recibos ou resultados incertos são preservados.
- **Agrupamento de teatro:** ofertas cujo slug contém `teatro` ficam retidas por
  `THEATER_GROUP_HOLD_SECONDS` (padrão 90, `0` desliga, máximo 300) em todos os
  destinos (Telegram, Canal 2, Discord e WhatsApp). Ao sair da retenção, as da
  mesma peça (título sem a data + mesma imagem; sem imagem, slug sem data e sem
  código) viram uma única mensagem em lista `data ➜ link`. A mais antiga lidera;
  as demais ficam `delivered` sem mensagem própria (`group_items_json` com
  `mergedInto`, evento `merged_into_group` no ledger) e não vão ao WhatsApp.
  Shows (sem `teatro` no slug) nunca são retidos.
- **Ledger e proteção:** cada tentativa, sucesso, falha, resultado incerto,
  edição, recuperação e mensagem ausente entra no sidecar `delivery_events`, sem
  adicionar colunas à tabela de ofertas. O ledger é idempotente e limitado por
  oferta; o estado autoritativo permanece no outbox, sem varredura periódica do
  histórico. `/decisions` e
  `/inventory` expõem apenas a linha do tempo sanitizada quando autenticados.
- **SLO e cota:** a fila mede idade e p95; novas entregas e o principal mantêm
  prioridade, enquanto comentários, imagens e manutenção secundária cedem antes
  da reserva de leituras do tier gratuito. Um alerta só abre após três violações
  consecutivas, sem bloquear o caminho crítico.
- **Operação:** falha de autorização da API primária alerta imediatamente;
  erros comuns exigem três ciclos, e sua credencial técnica gera aviso 14 dias
  antes de expirar. Também são monitorados três scans quebrados, webhook
  pendente/incorreto e ingresso novo sem comentário após três minutos. Texto
  marcado como `text_timeout` entra na fila de atualização tardia de imagem.
  Incidentes são deduplicados por chave, têm cooldown de seis horas e ficam no
  SQLite com resolução registrada.
- **Fontes:** mede por oferta se API ou HTML descobriu primeiro e a diferença em
  milissegundos. A página pública exclusiva de ingressos é independente da
  listagem geral. Alerta somente por listagem vazia/queda repetida, ausência de
  ciclos combinados saudáveis ou divergência total persistente; não alerta
  apenas porque ofertas esgotadas continuam aparecendo na API.
- **Autenticação:** uma sonda histórica confirmou que a API aceita somente o
  `Authorization` técnico e rejeita requisições sem ele; `X-Authorization`,
  login UOL, senha e token pessoal não são necessários. A API é a fonte primária
  de publicação; se a credencial técnica falhar, as duas páginas HTML públicas
  entram no mesmo ciclo como fallback degradado e o incidente é alertado.
  A renovação usa o [fluxo técnico já validado](../../docs/operations/uol-technical-oauth.md)
  e os insumos privados preservados no [runbook](../../docs/operations/uol-credential-renewal.md).
- **Latência:** o diagnóstico autenticado mede descoberta até Discord, Telegram,
  canal 2 e comentário para ofertas observadas após a ativação das métricas, com
  último valor, p50, p95 e máximo numa janela de 24 horas.

## Recursos

- Worker: `uol-telegram-shadow-pilot` (nome histórico preservado para manter o
  Durable Object e o baseline)
- Durable Objects: `UolTelegramShadow` (SQLite/outbox/polling/manutenção) e
  `UolTelegramMaintenance` preservado apenas para aposentar alarmes antigos
- Agendamento: polling em 30 segundos; manutenção global agregada em 60 segundos
- Estado: SQLite interno do Durable Object
- Modo padrão: `DELIVERY_MODE=live`; o modo operacional persistido é controlado
  por `POST /mode`
- Versão: o binding `WORKER_VERSION` expõe ID, tag e timestamp da versão
  publicada no diagnóstico operacional.
- Secrets obrigatórios: `ADMIN_TOKEN`, `UOL_API_AUTHORIZATION`, `TELEGRAM_TOKEN`,
  `TELEGRAM_CHAT_ID`, `CANAL2_ID`, `GRUPO_COMENTARIO_ID`,
  `TELEGRAM_WEBHOOK_SECRET`, `DISCORD_WEBHOOK_URL` e
  `DISCORD_IMAGE_CACHE_WEBHOOK_URL`, `BEEPER_GATEWAY_URL` e
  `BEEPER_GATEWAY_TOKEN`.
  Secrets legados `OPS_TELEGRAM_CHAT_ID` e `DISCORD_OPS_WEBHOOK_URL` não são
  usados para alertas operacionais; nenhuma remoção/rotação é necessária.
  O webhook de cache aponta para o segundo canal que recebe as ofertas comuns e
  também fornece suas thumbnails ao Telegram.
  Não há automação ativa de senha ou login pessoal.

Nenhum valor de secret é armazenado no GitHub ou neste diretório.

## Rotas

- `GET /livez`: liveness público, cacheável e sem consultar o Durable Object.
- `GET /health` e `GET /readyz`: readiness público mínimo; retornam `200` quando
  descoberta e entrega críticas estão prontas, inclusive durante adiamento
  deliberado da manutenção por cota. Esse adiamento aparece como degradação
  sanitizada; falha crítica retorna `503`.
- `GET /dashboard`: painel HTML operacional legado; aceita Bearer ou HTTP Basic
  com usuário `admin` e senha igual ao `ADMIN_TOKEN`. É diagnóstico opcional; o
  envio headless não depende dele.
- `GET /dashboard.json`: diagnóstico completo e autenticado, com versão,
  configuração booleana, contagens, execuções, latências e incidentes.
- `GET /offers`: últimas ofertas principais enviadas; JSON público sanitizado,
  cache de 30 segundos, ETag e limite máximo de 12.
- `POST /run`: polling manual autenticado; também garante os dois alarmes.
- `POST /maintenance`: manutenção manual autenticada, incluindo reconciliação HTML.
- `GET /maintenance-status`: próximo alarme de manutenção, autenticada.
- `POST /mode`: altera imediatamente o modo persistido para `live` ou `shadow`,
  autenticada; corpo JSON `{"mode":"shadow"}`.
- `POST /requeue-delivery`: reprocessa `offer`, `main`, `canal2`, `discord` ou
  `comment` em dead letter/quarentena. Requeue manual de `unknown` exige
  `/resolve-delivery`; nenhum `unknown` é liberado por prazo. O alvo
  `main_image` reabre uma única tentativa de trocar por foto (edição da mesma
  mensagem, sem reenvio) uma oferta que ficou só em texto (`text_timeout`) com
  as tentativas de upgrade esgotadas.
- `POST /resolve-delivery`: registra a confirmação humana de um resultado
  `unknown` como `sent` (com o ID externo) ou `not_sent` (retry seguro), sem
  duplicar silenciosamente. Para `beeper`, `sent` exige uma referência de
  evidência independente em `evidenceReference`. O resultado `closed` existe
  somente para encerrar um `unknown` histórico de comentário sem reenviar a oferta.
- `GET /decisions`: decisões recentes, autenticada.
- `GET /inventory`: inventário observado, autenticada.
- `GET /identity-diagnostics`: aliases ativos, autenticada.
- `POST /repair-identities`: reconciliação idempotente de aliases, autenticada.
- `POST /telegram-webhook`: entrada validada por secret para encaminhamentos
  automáticos do canal ao grupo de discussão.

As rotas autenticadas exigem `Authorization: Bearer <ADMIN_TOKEN>`.

## Fallback arquivado

Os workflows UOL estão desativados no GitHub e preservados fora da pasta de
execução em `.github/workflows-archive/`. O LaunchAgent foi removido do domínio
do usuário e preservado em `~/Library/LaunchAgents.disabled/`. Em rollback:

1. usar `POST /mode` com `shadow` para contenção imediata;
   `DELIVERY_MODE` funciona como padrão quando ainda não existe override
   persistido;
2. remover o webhook do Telegram antes de reativar um consumidor que use
   `getUpdates`;
3. restaurar conscientemente um workflow arquivado ou o LaunchAgent desativado;
4. investigar o Worker antes de uma nova promoção.

## Orçamento no tier gratuito

O polling mantém 2.880 consultas da API e 2.880 consultas da listagem pública de
ingressos por dia. API e ingressos são persistidos juntos em um snapshot
atômico por ciclo. A manutenção roda 1.440 vezes, consulta o HTML geral e
reutiliza a listagem de ingressos capturada há no máximo 45 segundos; só repete
essa consulta quando o snapshot está ausente, antigo ou degradado.
Browser Rendering não faz parte do Worker.

Telemetria de API, HTML, fontes, webhook e manutenção usa snapshots JSON, em vez
de uma linha por campo. Observações e cards conhecidos só tocam `last_seen_at` a
cada 15 minutos, salvo mudança real. Ciclos `no_change` entram no histórico
`runs` somente como amostra a cada 15 minutos; eventos, falhas e recuperações
continuam imediatos. O handler periódico rearma o alarme antes das leituras.
Contrato da API estável mantém frescor em memória e checkpoint durável a cada
15 minutos; alteração real é persistida imediatamente. Reconciliação da fila
reutiliza a linha carregada e não executa UPDATE quando status e motivos são iguais.

As leituras SQLite reais são medidas por `rowsRead` e acumuladas por dia UTC.
A manutenção para antes de invadir a reserva do polling principal. Se o custo
observado crescer, o polling desacelera automaticamente; sem orçamento seguro,
ele rearma para depois do reset diário. O alarme principal é rearmado antes de
qualquer leitura pesada, então uma falha de cota não interrompe a retomada.

O polling também grava uma assinatura da fotografia combinada das fontes
críticas. Quando a assinatura não muda, as consultas continuam em 30 segundos,
mas a reconciliação completa, as observações e o enriquecimento repetido são pulados;
entregas pendentes e probes críticos continuam ativos. Ofertas novas recebem
uma reserva de entrega própria e não ficam atrás de comentários, HTML ou
imagens antigas quando a manutenção entra em backoff.

`usageEstimate.durableObjectRowsReadToday` inclui contadores sanitizados por
etapa (`primary`, `delivery`, `tickets`, `maintenanceLedger`, `html`,
`comments`, `images` e `guard`). Eles servem para diagnóstico interno e não
incluem texto de ofertas, URLs privadas, tokens ou qualquer outro segredo.

A saúde de origem também usa a fotografia curta da API persistida no snapshot
de runtime. Assim, ciclos sem mudança continuam frescos para a reconciliação
API/HTML sem regravar `source_observations` a cada polling; uma falha ou um
snapshot antigo ainda cai para o caminho de degradação existente.

Quando a reserva de leitura ou gravação está ativa, o alarme de manutenção registra o
adiamento e rearma para a próxima janela segura, limitada pelo reset UTC. Isso é
degradação secundária, não indisponibilidade, enquanto descoberta, entrega e
alarme críticos continuam saudáveis. Falha ou resposta inválida das fontes
críticas desperta a reconciliação geral assim que houver orçamento. Os probes
de ingressos e as edições de esgotado não são reduzidos.
Alarmes seguintes respeitam `retryAt` sem regravar timestamps ou contadores.
Uma nova amostra agregada pode liberar a manutenção antes desse prazo.

Imagens já confirmadas, proxies válidos, edições sem alteração e tentativas
esgotadas ficam fora das filas de enriquecimento. A primeira entrega e o
upgrade tardio da mesma mensagem permanecem inalterados.

O diagnóstico calcula o orçamento em `usageEstimate.durableObjectRowsWrittenPerDay`.
Com polling de 30 segundos, 48 cards ativos na API e 48 no HTML, a projeção é
60.992 linhas/dia, incluindo checkpoints de linha/índice, alarmes e reserva de
20.000 para entregas e incidentes. É estimativa local; métricas agregadas da
conta são a evidência de consumo real. Novidades, índices, retries e outros
Workers podem elevar o custo; o guard não promete margem a partir dessa projeção.

### Métricas da conta e reserva de gravações

`POST /ingest-storage-usage` exige exclusivamente
`Authorization: Bearer <STORAGE_USAGE_INGEST_TOKEN>`. O token de admin ou de
Stories não autoriza esta rota. Corpo JSON de até 4 KiB:

```json
{"day":"2026-10-10","observedAt":"2026-10-10T12:00:00.000Z","accountRowsRead":1000,"accountRowsWritten":60000}
```

O coletor Oracle envia agregados GraphQL de todas as namespaces da conta a cada
15 minutos. `observedAt` descreve o instante da coleta, não o cadastro de oferta.
Só o dia UTC corrente, amostras de até 30 minutos, até 60 segundos no futuro e
inteiros seguros não negativos são aceitos. Regressão/ordem conflitante retorna
409, corpo inválido 400, autenticação inválida 401; duplicata retorna 200 com
`accepted:false` sem nova gravação. Sucesso: `{ok:true,accepted:true,budget:{...}}`.

A amostra fica em `runtime:account_storage_usage`; após recebê-la, o guard soma
os incrementos locais medidos até a próxima coleta. Aos 80.000 writes/dia ou
sem evidência fresca, trabalho opcional é adiado. Descoberta principal, probes
críticos, entregas e recibos continuam pelas proteções existentes. O reset é
00h UTC (21h de São Paulo), exige nova amostra e nunca presume consumo zero.
`globalFresh:false` degrada readiness como risco de orçamento de gravação.

`STORAGE_USAGE_GLOBAL_GUARD_ENABLED=false` é rollback explícito para a proteção
local de 80.000 writes; padrão de produção é global/fail-closed. Fixtures antigas
de runtime usam esse rollback para isolar testes; testes de economia ativam o guard.
Rollback não limpa filas, recibos, histórico ou credenciais. Falha do coletor não
deve ser tratada como consumo zero; sua credencial Cloudflare é somente leitura.

## Desenvolvimento e CI

O projeto usa Node.js 22.23.2. O caminho local padrão permanece curto para não
sobrecarregar o Mac:

- `npm test` ou `npm run check:fast`: testes puros em Node, sem `workerd`;
  a concorrência fica limitada a dois arquivos para não saturar Macs mais lentos;
- `node --test test/replay.test.js`: replay determinístico de entrega, imagem
  tardia, esgotamento/reabertura, timeout ambíguo, mensagem apagada e rajada de
  24 ofertas, sem tocar Telegram, Discord ou dados reais;
- `npm run test:worker`: integração real com rotas, SQLite Durable Object e
  alarmes, sem rede externa, produção ou secrets. O Workerd atual exige macOS
  13.5 ou superior; em versões anteriores, essa etapa roda no CI Linux;
- `npm run check:ci`: suíte completa, tipos, startup e bundle dry-run. Esse é o
  comando executado no Ubuntu pelo workflow `UOL Worker CI`;
- `npm run release`: caminho recomendado e fail-closed. Exige branch `main`,
  worktree limpo e `HEAD` idêntico ao `origin/main`; confirma via `gh` o workflow
  completo verde do SHA exato, incluindo o job `Testes e bundle`. Só quando o
  GitHub CLI não está instalado executa `check:ci` localmente sob Node 22;
  run ausente, pendente ou vermelho bloqueia. O deploy usa `wrangler --strict`,
  recebe tag `git-<sha>` e mensagem do commit, captura a Version ID sem etapa
  manual e executa o pós-deploy em modo `live`;
- `npm run release -- --dry-run`: valida source guard, tag e mensagem sem
  consultar CI, Cloudflare ou produção e sem publicar;
- `npm run deploy`: alias compatível de `npm run release`; usa exatamente o
  mesmo gate completo, deploy estrito e pós-deploy automático, sem caminho
  alternativo mais fraco;
- `npm run postdeploy:check`: cruza `/livez`, `/readyz` e o snapshot autenticado
  `/release-debt`, verificando versão,
  scan recente, alarme, modo, configuração, fila e incidentes críticos. Para
  exigir versão, use `EXPECTED_VERSION_ID` do deploy recém-publicado. Para modo,
  use também `EXPECTED_DELIVERY_MODE=live` ou `shadow`. A janela padrão de até
  60 segundos tolera somente a propagação da versão entre Worker e Durable Object;
  o gate continua falhando fechado se eles não convergirem.
  O relatório separa `published`, `runtimeVerified`, `debtVerified` e `ready`.
  Dívida histórica identificada no baseline privado não impede publicar correções;
  uma identidade nova bloqueia o próximo lote mesmo se a contagem total cair.
  O baseline original não é substituído a cada publicação. Veja o
  [procedimento operacional](../../docs/operations/2026-10-15-uol-reliability.md).

O workflow de CI não possui permissão de escrita, não lê secrets e nunca faz
deploy. Os testes Cloudflare usam `wrangler.test.jsonc`, isolado da configuração
de produção e com valores explicitamente fictícios. Um job Python 3.11 separado
instala `requirements.txt`, testa e compila o fallback legado. Outro job executa
testes e bundle dry-run do Worker Discord de rollback. Nenhum deles faz parte do
`check:fast` local do Worker principal.
Um quarto job testa offline monitor, supervisor, receptor push, gateway e
transporte compartilhado sob Python 3.11 e Node 22.

O workflow independente `UOL Worker Ready Monitor` consulta liveness e readiness
públicos do Worker e o `/readyz/uol` do gateway na Oracle. O cron é agendado a cada
cinco minutos; o GitHub pode atrasar sua execução.
Uma mudança para outage abre um único issue de
incidente; degradação histórica fica registrada sem transformar o job em falha
recorrente, e a primeira verificação saudável fecha o issue. Estado e assinatura
dos motivos são persistidos no mesmo update; oscilar para um estado anterior
continua sendo uma mudança, sem comentários repetidos.
Esse dead-man externo não depende do Mac, do Telegram ou de secrets e recebe
somente a permissão de issues necessária para registrar e encerrar o incidente.
O agendamento é ativo por padrão e não depende de variável de repositório.
`workflow_dispatch` continua disponível para uma prova manual controlada.

Publicação verificada em 10/09/2026: versão
`90adf006-38b7-4f02-a269-9c6ffa1a1631`, modo `live`, coleta em 30 segundos,
fila crítica zerada e verificador pós-publicação aprovado.

## Comandos

```bash
npm ci
npm test
npm run test:worker
npm run check:ci
npx wrangler secret list
npm run release
```
# Descoberta de ingressos fora da listagem

O [complemento de Stories do Instagram](../../services/uol-ticket-research/INSTAGRAM-MONITOR.md) usa um coletor no Oracle e entrada autenticada neste Worker. Imagem e link de campanhas têm fila e recibos próprios nos quatro destinos, sem modificar estoque ou a identidade das ofertas normais.

`TICKET_CODE_DISCOVERY_ENABLED=true` habilita uma fonte pública adicional. Usa
lacunas e até dois códigos vizinhos dos dois prefixos recentes corroborados por
links da API/listagem. O código começa com qualquer letra ASCII, seguida de
2 a 5 alfanuméricos. Preserva maiúsculas/minúsculas; não adivinha pontos ou a
ordem entre alfabetos. Por exemplo, `pPP` e `pPT` permitem procurar `pPQ`, `pPR`
e `pPS`. A página curta precisa revelar um alias completo; ambos são verificados
antes da oferta entrar na deduplicação e nas filas existentes.

Limites: quatro códigos por minuto, duas conexões simultâneas, até dois GETs por
código, 6.000 GETs/dia UTC, 64 candidatos e 96 registros no estado persistente.
Respostas negativas ficam elegíveis a nova consulta após dez minutos; páginas
encontradas, após cinco. A fila e o teto diário podem ampliar esses prazos.
Falhas/challenges/429 pausam a fonte por cinco minutos. O orçamento é
reservado antes da rede e sobrevive a reinícios. Também respeita a proteção de
cota de armazenamento já existente. Não cria Cron, OCR, browser ou sessão UOL.

Só lê páginas públicas; não segue redirects nem visita o botão de resgate.
Ausência na listagem não marca estas ofertas como esgotadas: exige duas ausências
na consulta direta, espaçadas. Login/challenge/timeout significam desconhecido.
A disponibilidade de resgate para uma conta não é comprovada pela página pública.

É uma cobertura adicional limitada, não um índice completo de ofertas ocultas.
Códigos distantes da janela, prefixos sem duas referências e páginas retiradas
antes da consulta podem não ser encontrados. `/health` inclui `ticketCodeDiscovery`
e os logs `uol_ticket_code_discovery` mostram tentativas, descobertas e orçamento.
O resgate automático continua separado deste monitor.
Cards encontrados recebem fingerprint SHA-256 do conteúdo e uma época de
disponibilidade confirmada. Snapshot igual não repete resolução/enriquecimento;
mudança real ou retorno após ausência confirmada continua elegível. Reservas
anteriores ao GET e resultados verificados persistem antes do handoff. Após
restart, um resultado pendente ainda é resolvido mesmo sem allowance para outro
GET; filas existentes preservam trabalho aceito antes de um crash.

Validação pública em 09/10/2026: partindo apenas dos links da listagem, o primeiro
lote gerou `pPQ`, `pPR`, `pPS` e `pPV`; confirmou a oferta `pPS` (13/10 Nubank
Parque SP) pelas páginas curta e completa. Nenhum botão de resgate foi visitado.
