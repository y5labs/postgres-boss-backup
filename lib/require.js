import inject from 'seacreature/lib/inject.js'
import path from 'path'
import { pathToFileURL } from 'url'

inject('command.require', async ({ args, log }) => {
  if (!args.length > 0) return
  try {
    const filename = path.resolve(process.cwd(), args[0])
    // ES modules have no require.cache; a unique query string forces a fresh load
    const url = pathToFileURL(filename)
    url.searchParams.set('t', Date.now())
    await import(url.href)
  }
  catch (e) {
    await log.error(e)
  }
})
