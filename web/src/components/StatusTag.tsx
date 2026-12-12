export type Status = 'built' | 'progress' | 'beta' | 'planned' | 'idea';

const LABEL: Record<Status, string> = {
  built: 'Built',
  progress: 'In progress',
  beta: 'Private beta',
  planned: 'Planned',
  idea: 'Idea',
};

/** An honest status label: what exists, what is private, what is only planned. */
export default function StatusTag({ status }: { status: Status }) {
  return <span className={`status-tag status-tag--${status}`}>{LABEL[status]}</span>;
}
