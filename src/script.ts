import { spawn } from 'node:child_process'
import { templateContext } from './render.js'
import type { ExecutionContext } from './types.js'

const commands = new Map([
  ['python', 'python3'],
  ['r', 'Rscript'],
  ['bash', 'bash'],
  ['typescript', process.execPath],
  ['javascript', process.execPath],
])

export function isScript(type: string): boolean {
  return commands.has(type)
}

export function scriptEnvironment({ pipeline, asset, window }: ExecutionContext, env = process.env) {
  const result: NodeJS.ProcessEnv = { ...env }
  for (const { key, inject_as } of asset.secrets ?? []) {
    if (env[key] === undefined) throw new Error(`Missing environment variable ${key}`)
    result[inject_as ?? key] = env[key]
  }
  for (const [key, value] of Object.entries(templateContext(pipeline, asset, window))) {
    if (key !== 'var') result['BRUIN_' + key.toUpperCase()] = String(value)
  }
  return {
    ...result,
    BRUIN_FULL_REFRESH: window.fullRefresh ? '1' : '',
    BRUIN_ENVIRONMENT: pipeline.environment,
    BRUIN_ASSET: asset.name,
    BRUIN_VARS: JSON.stringify(window.variables),
    BRUIN_VARS_SCHEMA: JSON.stringify(pipeline.variables),
  }
}

export async function runScript(context: ExecutionContext) {
  const { asset, pipeline, signal } = context
  const command = commands.get(asset.type)
  if (!command || !asset.file || asset.file.endsWith('.yml') || asset.file.endsWith('.yaml')) {
    throw new Error(`${asset.name}: supply a script asset file for ${asset.type}`)
  }
  if (asset.materialization) throw new Error(`${asset.name}: register an executor for materialized scripts`)
  const env = scriptEnvironment(context)
  signal.throwIfAborted()
  // Keep stdout reserved for the CLI's machine-readable result.
  const child = spawn(command, [asset.file], { env, cwd: pipeline.root, stdio: ['ignore', 2, 2] })
  let timer: NodeJS.Timeout | undefined
  function cancel() {
    child.kill('SIGTERM')
    timer = setTimeout(() => child.kill('SIGKILL'), 2000).unref()
  }
  signal.addEventListener('abort', cancel, { once: true })
  try {
    await new Promise<void>((resolve, reject) => {
      child.once('error', reject)
      child.once('close', (code, reason) => {
        if (code === 0) resolve()
        else reject(new Error(`${asset.name} exited with ${reason ?? 'code ' + code}`))
      })
    })
  } finally {
    clearTimeout(timer)
    signal.removeEventListener('abort', cancel)
  }
}
