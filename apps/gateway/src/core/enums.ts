/** Copied from the CRM's @crm/shared (only what the section 3 rules need). */
export const DEFAULT_TIMEZONE = 'America/Sao_Paulo';
export const MAX_FOLLOWUP_ATTEMPTS = 2;
/** SPEC 3.1 item 4. */
export const OPT_OUT_KEYWORDS = ['parar', 'sair', 'não quero', 'pare', 'remover'] as const;

export const PIPELINE_STAGES = [ 'NEW', 'AI_ENGAGED', 'QUALIFIED', 'WITH_HUMAN', 'PROPOSAL_OR_SCHEDULED', 'WON', 'LOST', 'DISQUALIFIED', 'NURTURE',] as const;
export type PipelineStage = (typeof PIPELINE_STAGES)[number];
export const TERMINAL_STAGES = ['WON', 'LOST', 'DISQUALIFIED'] as const satisfies readonly PipelineStage[];
export const isTerminalStage = (stage: PipelineStage): boolean => (TERMINAL_STAGES as readonly PipelineStage[]).includes(stage);
export type ConversationStatus = 'ai' | 'human' | 'closed';
