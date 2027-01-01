import { mkdtemp, rm } from 'node:fs/promises'
import { tmpdir } from 'node:os'
import { join } from 'node:path'

export function optional(name) {
  try {
    import.meta.resolve(name)
    return {}
  } catch (error) {
    if (error.code !== 'ERR_MODULE_NOT_FOUND') throw error
    return { skip: `Install ${name} to exercise its native runner` }
  }
}

export async function workspace(t) {
  const root = await mkdtemp(join(tmpdir(), 'bruin-adapter-'))
  t.after(() => rm(root, { force: true, recursive: true }))
  return root
}
