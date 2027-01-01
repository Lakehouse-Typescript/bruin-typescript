import { randomUUID } from 'node:crypto'
import { mkdir, readFile, rename, rm, writeFile } from 'node:fs/promises'
import { dirname } from 'node:path'

export function json(data: unknown, pretty = false): string {
  return JSON.stringify(
    data,
    (_key, value) => (typeof value === 'bigint' ? value.toString() : value),
    pretty ? 2 : undefined,
  )
}

export async function saveState(file: string, value: unknown): Promise<void> {
  const temp = file + '.' + randomUUID() + '.tmp'
  await mkdir(dirname(file), { recursive: true, mode: 0o700 })
  try {
    await writeFile(temp, json(value) + '\n', { mode: 0o600, flag: 'wx', flush: true })
    await rename(temp, file)
  } finally {
    await rm(temp, { force: true })
  }
}

export async function readState<T>(path: string): Promise<T> {
  try {
    return JSON.parse(await readFile(path, 'utf8')) as T
  } catch (error) {
    throw new Error(`Cannot read run state ${path}: ${error instanceof Error ? error.message : error}`, {
      cause: error,
    })
  }
}

// Exclusive creation coordinates separate invocations. A crash leaves a PID that a resume can reclaim.
export async function claim(file: string, operation: string) {
  await mkdir(dirname(file), { recursive: true, mode: 0o700 })
  const acquire = () => writeFile(file, String(process.pid), { flag: 'wx', mode: 0o600 })
  try {
    await acquire()
  } catch (error) {
    if ((error as NodeJS.ErrnoException).code !== 'EEXIST') throw error
    const pid = Number(await readFile(file, 'utf8'))
    const busy = new Error(`Another ${operation} is running at ${file}`)
    if (!Number.isSafeInteger(pid) || pid <= 0) throw busy
    try {
      process.kill(pid, 0)
    } catch (reason) {
      if ((reason as NodeJS.ErrnoException).code !== 'ESRCH') throw busy
      await rm(file)
      await acquire()
      return file
    }
    throw busy
  }
  return file
}
