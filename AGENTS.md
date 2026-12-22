# Regras para agentes no uol-bot

Vale para Claude, Codex, Antigravity e qualquer outro agente. Escrito em 18/11/2026 a partir dos incidentes de 17 e 18/11 (PRs #152–#160).

## Antes de começar

- Leia o quadro `~/Developer/GitHub/_coordination/saquettoOS.md`. Outras sessões costumam mexer no Worker ao mesmo tempo.
- Trabalhe num worktree próprio: `git -C ~/Developer/GitHub/uol-bot worktree add ../uol-bot-wt/<agente>-<tarefa> -b <agente>/<tarefa> origin/main`. Não edite o checkout `uol-bot` (main) diretamente.
- Para testar no worktree, ligue o `node_modules` do checkout principal: `ln -s ~/Developer/GitHub/uol-bot/cloudflare-workers/uol-telegram-shadow-worker/node_modules node_modules`. Antes de remover o worktree, apague o link.
- `npm run check:ci` regrava `worker-startup.cpuprofile`. Não comite esse arquivo: `git checkout -- worker-startup.cpuprofile`.

## Merge e release

- Merge só com `safe-merge leosaquetto/uol-bot <pr> --squash`.
- **Merge não implanta.** O deploy é `npm run release` no checkout principal, depois de `git checkout main && git pull --ff-only` e com o CI do `main` verde.
- **O release precisa de aprovação explícita do dono**, a cada vez.
- O release publica o HEAD do `main` inteiro. Se outra sessão mesclou depois de você, um único release leva os dois PRs. Antes de rodar, confira `npx wrangler deployments list` e o quadro, para não haver dois releases ao mesmo tempo.
- A verificação pós-deploy espera até 10 min enquanto o único erro for a versão nova propagando (`UOL_VERIFY_PROPAGATION_SECONDS`, padrão 600); os outros erros têm 30 tentativas de 5 s. Se ainda assim falhar com `version_metadata_mismatch`, rode de novo só a verificação: `EXPECTED_VERSION_ID=<versão> EXPECTED_DELIVERY_MODE=live npm run postdeploy:check`.
- O monitor da gcp-box (`ops/gcp-ready-monitor`) só avisa `version_mismatch` se durar mais de 15 min, mesmo junto de pendências da versão anterior; falha do próprio Worker (varredura ou alarme parados, HTTP) avisa na hora. Mudou `ready-alert.py`? Reinstale com `ops/gcp-ready-monitor/install.sh <ntfy.json>`.
- De madrugada (00h–06h BRT) o ciclo principal roda de hora em hora. A primeira leitura do `/readyz` numa versão nova antecipa um ciclo para daqui a 1 s, uma vez por instância (`versionCycleDue`), para a verificação pós-deploy não esperar até 1 h.
- Mudanças só em `scripts/`, testes ou docs não precisam de release, mesmo que o `safe-merge` lembre do release.

## Foto do canal principal e latência

- A foto só começa se ainda sobrar o timeout do Telegram (8 s) antes do prazo de texto (`MAIN_IMAGE_WAIT_SECONDS`, 60 s). A janela em que ela pode começar é `MAIN_PHOTO_WINDOW_SECONDS` (padrão 45 s depois da oferta ser vista; `photoMutationSafetySeconds` em `src/image-deadline.js`). Antes de 19/11/2026 ela era de 14 s e, com o Worker rodando a cada 30 s, cerca de 53% das ofertas perdiam a foto e esperavam 60–90 s pelo texto.
- Foto com resultado ambíguo continua virando "incerta" e nunca cai em texto duplicado. Não aumente a janela além de `MAIN_IMAGE_WAIT_SECONDS − 8`.
- Mudou `wrangler.jsonc`? Rode `npx wrangler types --include-runtime=false` e comite `worker-configuration.d.ts`; senão o `check:types` do CI falha.

## Custo zero: cota do Durable Object

- O gargalo do plano grátis são as **escritas** (cerca de 100 mil por dia; a previsão costuma ficar entre 60 e 65 mil). Nada de gravação extra por scan.
- Resolva em memória o que não precisa persistir, como a arte alternativa de uma oferta.
- Quando mexer em caminho quente, prove no teste de integração: compare `instance.storageUsage.rowsWritten` com e sem a mudança (veja `test-worker/offer-page-image.integration.test.js`).

## Pedidos para fora do Worker

- **Todo `fetch` para o Clube UOL ou o CloudFront dele precisa mandar `User-Agent: UOLTelegramCloudflare/1.0`.** O `fetch` do Worker não manda nenhum por padrão. Sem ele, `clube.uol.com.br` responde **405** e o CloudFront (`*.cloudfront.net/beneficios/…`) responde **403**. Isso derrubou a alternativa de imagem duas vezes (#157, #158) e deixou a sonda de esgotado cega (#159).
- O stub de `fetch` nos testes deve se comportar como o servidor real e recusar pedidos sem UA. Antes de confiar no stub, faça um pedido real com curl, com e sem UA.

## Imagem das ofertas no Telegram

- Quando a `imageUrl` da API dá 403, o upload usa a arte da página da oferta: a única URL em `/beneficios/`; `/beneficios_categorias/` é ignorada (`src/offer-page-image.js`).
- Para reabrir a foto de uma oferta que ficou só em texto (`text_timeout`, tentativas esgotadas): `POST /requeue-delivery {"id":"<id>","target":"main_image"}`. Isso edita a mesma mensagem. **Nunca use `target: "main"` para isso: reenvia a oferta como mensagem nova, duplicada.** Custa 2 gravações por oferta e precisa de aprovação do dono.

## Avisos no celular

- Vai na hora só o que é crítico ou pede ação do dono: foto de ingresso abandonada, credencial da API vencendo, contrato da API, entrega bloqueada (`operationalAlertRoute` em `src/operations.js`).
- Os outros warnings (fontes, API oscilando, webhook, fila) vão num **resumo diário às 09:00 BRT**. A lista é configurável por `OPS_DIGEST_KINDS` (`none` manda todos na hora).
- O texto do aviso é montado no envio: resumo fixo, título da oferta e ação. Nunca use `incidents.details` no aviso, porque pode conter erro bruto do provedor.
- Alerta novo precisa de tolerância maior que o tempo normal do fluxo; senão ele vira alarme que se resolve sozinho.
- Supervisor da Oracle e monitor da gcp-box seguem a mesma regra desde 10/12/2026: na hora só o que pede ação (lista em `IMMEDIATE_PREFIXES`), um aviso por episódio, o resto no resumo das 09h (`services/uol-ticket-research/INSTAGRAM-MONITOR.md`).

## Onde ver o estado (admin, token em `~/.config/uol-ticket-research/shadow-admin-token`)

| Rota | Serve para |
|---|---|
| `/readyz` | saúde e versão em produção |
| `/dashboard.json` | resumo; `recent` mostra só 8 ofertas |
| `/decisions?limit=100` | até 100 ofertas, **com** os campos de imagem (`mainMessageKind`, `telegramImageStrategy`, `mainImageUpgradeError`) |
| `/inventory?limit=300` | até 300 ofertas, com a sonda de esgotado (`ticketProbeLastResult`), **sem** os campos de imagem |

## Entrega incerta (timeout do Telegram)

- Oferta que **não é ingresso** e cai em entrega incerta (`ambiguous:telegram_*`) é fechada na hora, sem reenviar e sem alerta (`closeUnknownMain`, evidência `operator:auto-non-ticket-ambiguous`). Decisão do dono em 19/11/2026: duas ofertas comuns presas 16 h derrubaram o `/readyz` para 503 e geraram um aviso por hora.
- O mesmo vale para o **comentário** da oferta (`closeUnknownComment`): oferta comum com comentário incerto fecha sozinha. Fechar o comentário à mão (`/resolve-delivery` com `target:"comment","outcome":"closed"`) também reconhece o incidente `delivery-queue:<id>:comment`; antes não reconhecia e o `/readyz` ficou em 503 por 20 h (20/11), porque a recuperação espera um recibo de comentário que um comentário fechado nunca tem.
- Ingresso continua em `delivery_unknown` e vai ao dono. Para fechar à mão: `POST /resolve-delivery {"id","target":"main","outcome":"closed","evidenceReference":"operator:<motivo>","expectedGeneration","expectedAttempt","expectedUnknownAt"}` (valores em `/decisions`, na `deliveryTimeline`).

## Nunca desistir de vez (regra do dono, 30/11/2026)

- Limite de tentativas só muda o ritmo. O WhatsApp do Drops tenta de novo a cada 5 min para sempre e refaz conexão muda; só sessão encerrada ou substituída espera o dono.
- Cada passo do envio tem prazo; depois do despacho, estouro vira `unknown` e não é reenviado.
- Avisos saem pelo ntfy próprio; incidente aberto é relembrado diariamente; o monitor do Worker avisa quando ele mesmo falha 3 vezes.
- Mudou `services/` ou `ops/`? Merge não instala: copie o arquivo para o servidor com backup e confira o hash.

## Agrupamento de datas

- Datas do mesmo evento viram uma mensagem: mesmo título sem a data e mesma arte. A arte é o último identificador do nome da imagem; o Clube acrescenta um prefixo a cada cópia (até 30/11/2026 a chave usava a URL inteira e nada agrupava).
- **Show sai o mais rápido possível (regra do dono, 30/11), inclusive Nubank Parque, Tokio Marine e Morumbis:** nunca espera. A data que está na vez leva junto as que já estão na fila.
- Teatro espera 90 s pelas outras datas. Show só agrupa com título datado e com o que chegou na mesma busca. Datas que chegam bem depois saem à parte.
- Cada data esgota sozinha: o post é reeditado no canal principal, no Canal 2 e no Discord, e só fica `[ESGOTADO]` quando todas esgotam. O WhatsApp não é editado.
- Os líderes dos últimos 7 dias ficam em `metadata.grouped_leaders`.

## Nada para o resto (decisão do dono, 30/11/2026)

"Incerta ou esgotada não tem que parar: dispensa e segue com os outros." Um WhatsApp incerto deixou o `/readyz` em 503 de 25 a 30/11, e o monitor só avisa quando o estado muda, então falhas novas ficavam escondidas.

- Dívida de entrega com mais de `OPS_DELIVERY_DEBT_GRACE_HOURS` (padrão 1 h) sai de `checks` no `/readyz` e aparece em `agedDeliveryDebt`; o incidente vira aviso. `/release-debt` continua com o total. Item sem data conta como novo.
- WhatsApp esgotado ou incerto além do prazo vira `closed_unverified`: não é reenviado, sai da fila e gera um aviso para conferir o grupo.
- Oferta com erro no processamento vai para o fim da fila e, após 10 tentativas, é dispensada com aviso. Erro de armazenamento ou cota não dispensa ninguém.
- Falha na descoberta não segura a entrega do que já estava pronto, e a trava da varredura sempre é solta.
- Não use `LIKE` com padrão montado a partir de dados: o SQLite do Durable Object recusa acima de 50 bytes. Use `instr`.
- Todo laço sobre ofertas isola o erro de cada item, com teste que provoca a falha (`test-worker/stall-regressions.integration.test.js`).

## Testes de integração (vitest)

- Ofertas com "teatro" no link ficam retidas 90 s para agrupamento. No teste, use `THEATER_GROUP_HOLD_SECONDS = "0"`.
- Ingresso só vai ao canal principal depois do Discord: o teste precisa de `discord_message_id`, `discord_sent_at` e `DISCORD_WEBHOOK_URL`.

## Ao terminar

- Registre toda falha (build, check, release, produção) no quadro: o que, causa, correção, prevenção.
- Avise o dono: `printf '%s' '<resumo>' | claude-notify --id <id-estável>`.
- O Main guard pode avisar "entrou no main sem PR" se a API do GitHub atrasar. Desde o #160 ele tenta de novo por ~60 s; se ainda assim acusar, confira `gh api repos/leosaquetto/uol-bot/commits/<sha>/pulls` antes de tratar como incidente.
