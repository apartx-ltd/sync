import { memoryJournal } from '../src/server/index'
import { describeJournalContract } from './support/journal-contract'

describeJournalContract('memory', async () => {
  let t = 1_000
  const journal = memoryJournal({ now: () => t })
  return Object.assign(journal, { advance: (ms: number) => void (t += ms) })
})
