export default function DQBadge({ score }) {
  if (score === null || score === undefined) {
    return (
      <span className="dq-badge unknown">
        <span className="dq-dot" />
        No DQ
      </span>
    )
  }

  let cls = 'good'
  if (score < 70) cls = 'bad'
  else if (score < 90) cls = 'warn'

  return (
    <span className={`dq-badge ${cls}`}>
      <span className="dq-dot" />
      DQ {score}%
    </span>
  )
}
