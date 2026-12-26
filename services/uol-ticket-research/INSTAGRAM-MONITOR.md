# Instagram como complemento do UOL bot

**Atualização de 16/10/2026:** a execução deve permanecer no Oracle. O usuário priorizou receber Stories por push e autorizou testar FBNS, inclusive como canal principal da conta dedicada. `leotheblueblur` é perfil diagnóstico, separado da produção. O monitor conserva `push_only` enquanto essa recepção é comprovada; os controles de polling e JSON preparados não foram ativados. Diagnóstico, bloqueio 429 e critérios atuais em [INSTAGRAM-FBNS.md](INSTAGRAM-FBNS.md). A decisão de 15/10 abaixo é histórica.

Plano autorizado em 09/10/2026: instalar o coletor no Oracle existente, integrar ao Worker atual e enviar o Story de `pQg` aos quatro destinos. O ensaio isolado de 72 horas não é requisito para ativar; estabilidade será observada depois. Esta integração não depende do Mac ou do Codex aberto.

**Estado verificado em 10/10/2026:** monitor ativo e habilitado para reiniciar com o Oracle. O Story `4004391581161830448`, campanha `pQg` de 11/10 no Teatro J. Safra, teve imagem confirmada nos quatro destinos. Os dois canais Telegram e o Discord mantiveram os IDs originais; a foto WhatsApp foi enviada uma vez. A fila local está entregue.

**Decisão de 15/10/2026:** após aviso de comportamento automatizado, o usuário
escolheu somente push (`pushMode: "push_only"`), sem consultas periódicas ou
varredura de segurança. Um sinal pendente válido dispara a coleta; sem sinal,
não há descoberta de Stories. A recepção real de push continua sem comprovação.
O backoff de autenticação, sessões, inscrição, filas e recibos são preservados.
Sinais antecipados têm até quatro tentativas em dez minutos, com espera e estado
durável. Lista vazia/antiga não conclui o sinal exato; esgotamento fica explícito
e é avisado pelo supervisor. O receptor registra descartes por motivo sem conteúdo
privado. Isso não reativa polling nem comprova recepção real de push.

## Conta WhatsApp compartilhada — 14/10/2026

A conta remetente foi trocada no Saquetto Drops, no Oracle. O coletor Instagram
continua enviando somente para a entrada do Worker; não guarda outra sessão
WhatsApp. Gateway, tokens, destinos e chaves de deduplicação permanecem iguais.
Uma entrega normal via gateway teve recibo de participante após a troca; esse
recibo não é um novo teste de Story nem uma prova de Web Push. A troca não
autoriza promover o intervalo de coleta de 120 para 1800 segundos.

O [runbook do remetente](../saquetto-drops/README.md#replacing-the-whatsapp-sender)
separa autenticação, destinatários e histórico. O
[registro de publicação](ROLLOUT-2026-10-10.md#troca-do-remetente-whatsapp--14102026)
preserva as validações realizadas e suas limitações.

## Caminho de execução

O receptor dedicado, o modo atual `push_only` e o gate do modo alternativo `event` com consulta de segurança estão documentados em [INSTAGRAM-PUSH.md](INSTAGRAM-PUSH.md). A escolha de somente push não representa prova de recebimento real e não altera a comprovação histórica abaixo.

1. `uol-instagram-monitor.service` aguarda sinais do receptor dedicado no Oracle. Em `push_only`, só lê `@clubeuol` por HTTP quando existe sinal pendente e o backoff/orçamento permitem; não agenda consultas de segurança. A sessão dedicada e cookies atualizados ficam privados no servidor. Não há navegador por ciclo nem login UOL. O intervalo original de 120–130 segundos pertence ao piloto histórico.
2. Extrai o sticker e a imagem original do mesmo objeto do Story. Vídeos usam sua imagem de capa. Apenas links canônicos em `https://clube.uol.com.br/campanhasdeingresso/<codigo>-<slug>` entram na fila; outros benefícios são ignorados. Não usa OCR para decidir elegibilidade.
3. Envia à entrada autenticada do Worker existente. A fila de Stories usa `(Story ID, link)` e recibo independente para Discord, Telegram principal, Canal 2 e WhatsApp. Uma campanha já anunciada pelo bot pode receber este complemento de Story, sem alterar o registro de estoque da oferta.

## Resultado em cada destino

| Destino | Mensagem |
| --- | --- |
| Discord de ingressos | Imagem do Story e link público; recibo da mensagem e confirmação de mídia pelo proxy |
| Telegram principal | Foto do Story com legenda e link |
| Telegram Canal 2 | Cópia da foto confirmada no principal |
| WhatsApp já configurado | Foto inteira e legenda com link, com confirmação pelo transporte Baileys |

Não há novo destino, token de canais no coletor ou conta WhatsApp adicional. O Worker usa seus segredos e destinos existentes. A imagem do Discord fornece o proxy permitido pelo gateway WhatsApp; os bytes da foto são preservados. As ofertas normais continuam usando o formato anterior de cartão.

O Oracle baixa a foto uma vez, sem enviar cookies ao CDN, e encaminha os bytes ao Worker. São até vinte leituras de imagem por janela de 24 horas, com tamanho limitado a 3 MiB. O Discord recebe a foto por upload, sem depender do acesso do Cloudflare ao Instagram. Uma mensagem já publicada sem mídia pode ter sua foto reparada por PATCH no mesmo ID, até duas tentativas por transporte, sem criar outra mensagem. Os bytes não são guardados no SQLite do Worker; no Oracle ficam na fila privada só até entrega ou expiração.

Forwards automáticos de Stories no grupo de comentários do Telegram são separados das ofertas normais. Isso impede que o Story confirme uma oferta ambígua ou receba edição de esgotamento/comentários destinados à oferta original.

## Avisos de entrega do supervisor (09/12/2026)

- O monitor exporta em `outboxProgress.items` (até 10 Stories) o estado de cada destino: Telegram (`main`), Canal 2, Discord e WhatsApp (`beeper`), só com status e código de erro.
- **Destino recusado** (`held` com `upstream_http_*` ou `retry_limit_reached`, que o Worker não tenta de novo): uma linha por Story no resumo diário, com o destino, o motivo e onde já saiu; fecha quando o Story sai da fila (entregue ou expirado). Esse Story não conta mais como pendente.
- **Destino esperando** há mais de 15 min sem progresso: o aviso `delivery_backlog` diz o Story e o destino.
- **Código instalado × `main`:** uma vez por dia o supervisor compara, pelo SHA do blob, os `.py`/`.js` de `/opt/uol-instagram-monitor`, `/opt/beeper-preview-gateway/src` e `/opt/saquetto-drops/src` com o `main` público (3 GETs sem credencial em `api.github.com`). Diferença com mais de 1 dia entra no resumo diário; falha na consulta tenta de novo a cada hora e avisa depois de 3 dias sem comparar. Origem: o uol-bot#171 ficou 12 dias sem instalação e os Stories com código "q…" não foram ao WhatsApp.

## O que avisa na hora e o que vai no resumo (10/12/2026)

- Decisão do dono ("acho eles chatíssimos"): na hora só o que pede ação ou impede entrega: serviço parado, monitor sem sinal de vida, recepção push bloqueada, sessão do Instagram, entrega de Story parada há 15 min (`delivery_backlog`), armazenamento do push em 80%, disco da Oracle e credencial vencendo (`IMMEDIATE_PREFIXES`). Esses relembram uma vez por dia e avisam quando resolvem.
- O resto (métricas e cota da Cloudflare, Story recusado, coletas do Instagram, descartes do push, código diferente do `main`, supervisão retomada) vai num **resumo diário às 09h BRT** ("UOL: resumo do dia (Oracle)"), com o que abriu, o que fechou e o que continua aberto. Sem nada a dizer, não manda.
- O monitor da gcp-box (`ops/gcp-ready-monitor`) manda um aviso por episódio: Clube fora do ar só depois de 30 min, outra queda depois de 15 min, "degraded" sozinho nunca; um "UOL normalizado" depois de 10 min saudável.

## Limites, sessão e recuperação

- Uma coleta de cada vez; até dois GETs Instagram por ciclo e 1.440 reservados em uma janela móvel de 24 horas. A reserva é persistida antes da rede e sobrevive a crash/reinício. Até vinte novos avisos de Story por dia no Worker, com cinquenta registros recentes.
- HTTP 200 sem payload reconhecido é inconclusivo. Falhas transitórias usam espera crescente. Autenticação pendente tira só aquela conta do revezamento por seis horas (veja "Duas contas"); 429 respeita `Retry-After`, com pelo menos uma hora, e vale para as duas contas (mesmo IP). Não troca IP nem contorna desafios.
- Atualização de `Set-Cookie` é automática e privada; aceitação da sessão por tempo ilimitado não é garantida. Um desafio real pode exigir renovação. O monitor continua vivo, registra o motivo e publica seu estado operacional.
- O coletor publica estado a cada mudança e pelo menos a cada quinze minutos. O Worker expõe saúde separada da coleta UOL e usa o destino operacional já configurado para falhas de autenticação/limite e recuperação, sem cair nos canais públicos.
- Retentativas da entrada do Worker são idempotentes. Destinos confirmados não são reenviados. Telegram/Discord ambíguos não são repetidos automaticamente; WhatsApp reconcilia a mesma chave e corpo com seu ledger de recibos. Fila e entrega continuam independentes da coleta Instagram.
- O modo `shadow` do bot suspende também os envios de Stories; retorno a `live` retoma só pendências. A sentinela de resgate permanece pausada.

Os intervalos limitam o tráfego, mas não estabelecem uma quota oficialmente segura do Instagram. Publicação de Story não comprova estoque, elegibilidade ou início de cadastro da campanha.

## Duas contas (dono, 10/12/2026)

Em 10/12 a única conta pediu "não sou robô" às 15h29 UTC e o monitor ficou cego por 6 h: o Story do Rap in Cena POA saiu com 3 h de atraso e o da Ivete em Campinas não saiu. Desde então o monitor aceita duas contas dedicadas (nenhuma é a pessoal do dono), listadas em `config.json` como `"instagramAccounts": ["a", "b"]`. A conta `a` usa `session.json`; a `b`, `session-b.json`. Sem a chave, só a `a` (comportamento antigo).

- **Revezamento:** cada leitura usa a próxima conta disponível; cada uma faz metade das leituras (`instagramAccounts.<id>.reads` no `status.json`).
- **Troca imediata:** `auth_required` (inclui o desafio "não sou robô" e sessão inválida) tira só aquela conta por 6 h (suspensão: até 1 h). A outra lê o mesmo sinal no ciclo seguinte (~2 s), e a leitura perdida não gasta uma das 4 tentativas do sinal. O `sourceStatus` só vira `auth_required` quando nenhuma conta pode ler.
- **Leitura inconclusiva:** se uma conta recebe resposta sem Stories reconhecíveis (por exemplo, só a casca do app), a outra lê o mesmo sinal uma vez, na hora. Se as duas falharem no mesmo sinal, vale a espera comum. 429 nunca passa a vez (o IP é o mesmo).
- **Volta rápida:** a conta caída tenta uma vez quando chega um sinal novo (atalho do iPhone ou push), no máximo a cada 30 min (`ACCOUNT_PROBE_SECONDS`). Se ler, volta ao revezamento na hora. Importar uma sessão nova (arquivo trocado) também a devolve na hora.
- **Conta deslogada** (`invalid_session_file`: o Instagram encerrou a sessão e o arquivo ficou sem `sessionid`): resolver pelo app não recupera; só importar a sessão de novo (abaixo). O aviso diz isso.
- **Avisos:** o supervisor avisa na hora `instagram_auth:<conta>` dizendo qual caiu e qual segue lendo, e "Resolvido" quando ela lê de novo. Com todas caídas, também `instagram_auth` ("nenhum Story é lido"). O resumo do supervisor (`instagramAccounts`) mostra estado, leituras, última leitura, queda e volta de cada conta.

### Importar a sessão de uma conta

O dono faz o login; o agente nunca digita senha nem vê cookies. No Mac:

```sh
node services/uol-ticket-research/import_session.mjs --account b
```

O script abre o Google Chrome com um perfil vazio e temporário, com DevTools só em 127.0.0.1. O dono entra na conta dedicada e resolve qualquer desafio. Quando aparecem os cookies de login, o script manda a sessão pela entrada padrão do SSH (`~/.config/uol-ticket-research/server.json`) para `session_import.py` na Oracle, que filtra os cookies que o monitor usa, guarda os cabeçalhos de navegação (sem eles o Instagram devolve só a casca do app, sem Stories: aconteceu com a conta B em 11/12; o script os copia da navegação do próprio Chrome até `/stories/clubeuol/` e, se vierem vazios, a Oracle usa os da conta A), valida com o próprio carregador do monitor, recusa a mesma conta do Instagram sob duas letras e grava `session-b.json` 0600 do usuário `uol-instagram-monitor`. Só imprime a letra, o número de cookies e o resultado. Depois fecha o Chrome e apaga o perfil temporário. Não saia da conta no Chrome: sair invalida a sessão.

## Arquivos e operação

## Entrar de novo pelo iPhone (24/12/2026)

No saquettoOS, Clube UOL → Contas do Instagram, o aparelho com papel `owner` vê cada conta (lendo ou deslogada, última leitura) e entra de novo. O app envia só os cookies do login ao Worker (`POST /instagram-accounts/session`), que os guarda por no máximo 30 minutos. O monitor busca a cada 60 s (`/instagram-relogin`, token de ingest), usa o user-agent e os cabeçalhos que já tinha, lê os Stories com a sessão nova e só então troca o arquivo; depois o Worker apaga os cookies. Recusa: outra conta na mesma letra, a mesma conta nas duas letras, sessão que não lê. Teste de 24/12: login feito num WebKit com user-agent de iPhone leu 5 Stories da Oracle com a identidade de computador. `phoneRelogin: false` no `config.json` desliga.

Código no Oracle: `/opt/uol-instagram-monitor/{instagram.py,monitor.py,trial.py,session_import.py,relogin.py}`. `trial.py` fornece utilitários privados ao monitor; o ensaio de 72 horas não é executado por esta unidade.

Estado em `/var/lib/uol-instagram-monitor` (0700, usuário próprio): `session.json` (e `session-b.json` da segunda conta), `config.json`, `monitor.sqlite`, `status.json` e `monitor.lock`. Arquivos de sessão e configuração são 0600. O token de ingest só permite as rotas Instagram, não administração ou resgate. URLs assinadas da mídia ficam apenas no armazenamento privado; relatórios e recibos não as retornam.

Rotas no Worker, com `INSTAGRAM_STORY_INGEST_TOKEN`:

- `POST /ingest-instagram-story`: imagem, Story ID, datas e link da campanha; retorna recibo por destino.
- `GET /instagram-story-status`: recibos e saúde sanitizada do coletor.
- `POST /instagram-monitor-heartbeat`: estado sanitizado da coleta, sem cookies ou corpo HTML.

Checagem sem nova consulta ao Instagram:

```sh
sudo systemctl status uol-instagram-monitor --no-pager
sudo cat /var/lib/uol-instagram-monitor/status.json
```

Interromper apenas este complemento: `sudo systemctl stop uol-instagram-monitor`. Preservar bancos e sessão. O status do processo deve ser combinado com `sourceStatus`, última leitura válida e recibos; processo ativo sozinho não comprova coleta saudável.

### Fallback da tela “Ver story”

`browserGateFallback: true` habilita um fallback local no Oracle, preservando
`collectionBackend` e `pushMode`. Ele só abre um navegador quando o transporte
primário termina em `unknown/no_validated_story_structure`. `found`, `empty`,
autenticação, HTTP 429, erro de rede e payload inválido nunca acionam esse caminho.

`instagram_browser.py` envia a sessão existente do próprio Oracle por stdin ao
helper `instagram_browser.mjs`; cookies não aparecem em argv, logs ou resultados.
O helper usa o `playwright-core` já instalado em `/opt/saquetto-drops` e Chrome
local, com sandbox. Na página exata de Stories do `clubeuol`, clica uma única vez
em um botão visível e inequívoco **Ver story / View story**, somente se ainda não
houver dados estruturados do perfil. Lê novamente o JSON carregado e aplica o
mesmo parser Python de IDs, datas, imagens e destinos. Não realiza login, troca de
conta/IP nem contorna desafios ou 429.

A reserva anterior à rede aumenta conservadoramente em duas ações de coleta
(navegação e possível clique), inclusive quando o HTTP primário já resolve. O
teto diário, lock e backoff são os existentes. Recursos normais da página não
são consultas adicionais do coletor. O processo do navegador é descartado no
fim da tentativa; prazo externo de 45 segundos encerra também seus filhos.

Implantar `instagram_browser.py`, `instagram_browser.mjs` e `monitor.py` em
`/opt/uol-instagram-monitor`, e o drop-in opcional
`deploy/uol-instagram-browser.conf` em
`/etc/systemd/system/uol-instagram-monitor.service.d/browser.conf`. Ele aumenta
apenas os limites do monitor para um navegador temporário; mantém
`NoNewPrivileges`, `ProtectSystem`, `ProtectHome` e `PrivateTmp`. Após atualizar
atomicamente a configuração privada: `systemctl daemon-reload` e restart apenas
de `uol-instagram-monitor`. Verificar `status.json`, `lastResult.browserFallback`,
`lastResult.gateClicked` e o motivo/resultado real; processo ativo sozinho não
prova que a tela de confirmação foi observada em produção.

## Validação

Testes locais do parser/mídia, orçamento, fila/reinício, modo do bot, isolamento de forwards, recibos por destino e foto WhatsApp. O Worker passa pela CI/release do projeto; a ativação verifica leitura autenticada no Oracle e envio real do Story autorizado, sem mensagens sintéticas para grupos.

## Prova de operação

- Serviço ativado em 09/10/2026 às 22:15 (São Paulo); confirmação final em 10/10/2026 às 05:45.
- Até a confirmação final: 200 ciclos e 400 GETs Instagram, sem falha de coleta registrada. Uma leitura de mídia foi reservada pelo monitor para a foto entregue. As provas manuais anteriores foram separadas desse contador.
- Reinício do serviço preservou início, contador e fila. A sessão continuou aceita após o reinício, com consultas reais posteriores. Isso comprova retomada curta; não comprova validade ilimitada da sessão.
- Discord, Telegram principal, Canal 2 e WhatsApp retornaram recibos com imagem confirmada. O Discord recebeu o reparo da foto na mesma mensagem, sem novo post. WhatsApp confirmou o formato `story_photo` no transporte compartilhado.
- O recibo WhatsApp evoluiu para `participant_receipt`. A mídia recebida pelo sender manteve JPEG, 191.264 bytes e 828×1472 pixels, iguais ao arquivo obtido no Oracle.
- CI da revisão `9040c69a5` passou. Worker publicado: versão `4373a95c-50e6-4030-bfba-b4db64e646db`, em `https://uol-telegram-shadow-pilot.leosaquetto.workers.dev`.
- O pós-deploy global continuou recusado por incidentes/entregas antigas já presentes antes desta integração (`critical_incidents`, `dead_letters`, `unknown_deliveries`, `maintenance_dead_letters`). Não foi declarado Ready global nem alterado esse ledger antigo. As rotas autenticadas do complemento, coleta e recibos reais foram validados separadamente.

Provas sanitizadas locais em `~/.local/share/uol-ticket-research/proofs/`: `instagram-monitor-activation.json`, `instagram-monitor-restart.json`, `instagram-production-photo-bytes-cycle.json`, `instagram-monitor-final-status.json` e `instagram-whatsapp-photo-confirmation.json`. Esses arquivos não incluem sessão, tokens, IDs de grupos, URLs assinadas ou imagem codificada.

Estabilidade por 72 horas e renovação de login ainda são acompanhamento de operação; o serviço contínuo permanece ativo depois desse prazo e não é suspenso automaticamente pelo ensaio isolado.
