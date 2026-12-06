export type Status = 'built' | 'beta' | 'planned' | 'idea';

const LABEL: Record<Status, string> = {
  built: 'Built',
  beta: 'Private beta',
  planned: 'Planned',
  idea: 'Idea',
};

/** An honest status label: what exists, what is private, what is only planned. */
export default function StatusTag({ status }: { status: Status }) {
  return <span className={`status-tag status-tag--${status}`}>{LABEL[status]}</span>;
}
