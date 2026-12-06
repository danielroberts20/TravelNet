export interface Run { text: string; bold?: boolean; italic?: boolean }
export type Block =
  | { type: 'p'; runs: Run[] }
  | { type: 'ul'; items: Run[][] }
  | { type: 'table'; head: Run[][]; align: ('left' | 'right')[]; rows: Run[][][] };
export function inline(text: string): Run[];
export function parse(md: string): Block[];
