import { memoryJournal } from '../src/server/index'
import { describeJournalContract } from './support/journal-contract'

const settings = { keep: 5, runTimeout: 1_000 }

describeJournalContract(
  'memory',
  async () => {
    let t = 1_000
    const journal = memoryJournal({ ...settings, now: () => t })
    return Object.assign(journal, { advance: (ms: number) => void (t += ms) })
  },
  settings,
)
