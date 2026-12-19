/** WhatsApp Cloud API webhook payloads, in the exact shape Meta sends them. */
const value = (phoneNumberId: string, rest: Record<string, unknown>) => ({
  object: 'whatsapp_business_account',
  entry: [
    {
      id: '102290129340398',
      changes: [
        {
          value: { messaging_product: 'whatsapp', metadata: { display_phone_number: '15550783881', phone_number_id: phoneNumberId }, ...rest },
          field: 'messages',
        },
      ],
    },
  ],
});

export function metaTextMessage(phoneNumberId: string, o: { from?: string; id?: string; text?: string; timestamp?: number } = {}) {
  const from = o.from ?? '5511987654321';
  return value(phoneNumberId, {
    contacts: [{ profile: { name: 'Lead Teste' }, wa_id: from }],
    messages: [
      {
        from,
        id: o.id ?? `wamid.HBgNNTUxMTk4NzY1NDMyMRUCABIYFjNFQjBDNzE5${Date.now()}`,
        timestamp: String(o.timestamp ?? Math.floor(Date.now() / 1000)),
        text: { body: o.text ?? 'Oi, quero saber o preço do plano' },
        type: 'text',
      },
    ],
  });
}

export function metaStatus(phoneNumberId: string, o: { id: string; status: 'sent' | 'delivered' | 'read' | 'failed'; to?: string; timestamp?: number }) {
  return value(phoneNumberId, {
    statuses: [
      {
        id: o.id,
        status: o.status,
        timestamp: String(o.timestamp ?? Math.floor(Date.now() / 1000)),
        recipient_id: o.to ?? '5511987654321',
        conversation: { id: 'b1a2c3d4e5f60718293a4b5c6d7e8f90', origin: { type: 'service' } },
        pricing: { billable: true, pricing_model: 'PMP', category: 'service' },
        ...(o.status === 'failed' ? { errors: [{ code: 131026, title: 'Message undeliverable' }] } : {}),
      },
    ],
  });
}
