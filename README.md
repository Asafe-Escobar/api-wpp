# IABIO WhatsApp gateway

Gateway WhatsApp (Baileys) do IABIO, separado do CRM: repo, Postgres e Redis próprios.
Regras de envio: `SPEC.md` seção 3. Contrato com o CRM: `gateway-split.md` e `packages/gateway-contract`.

- `packages/gateway-contract`: tipos + Zod da API `/v1` e dos webhooks, assinatura HMAC (copiado no CRM).
- `packages/whatsapp-provider`: interface 5.1, driver Baileys 7.2.4 (versão fixa), normalizador, mock.
- `apps/gateway`: instâncias, sessões cifradas, OutboundQueue (BullMQ), Number Guard, API `/v1`, outbox de webhooks.

```sh
pnpm install && pnpm build && pnpm test
cp .env.example .env   # preencha
pnpm --filter @iabio/gateway db:migrate && pnpm --filter @iabio/gateway start
```

Testes usam o provider mock e PGlite: nenhum conecta número real. Atualizar o Baileys só em PR
separado com teste manual de pareamento (SPEC 3.5).
