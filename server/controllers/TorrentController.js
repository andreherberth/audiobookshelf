const Logger = require('../Logger')
const Database = require('../Database')
const fs = require('../libs/fsExtra')
const TorrentManager = require('../managers/TorrentManager')
const uploadPath = require('../utils/uploadPath')

const MAX_TORRENT_FILE_BYTES = 10 * 1024 * 1024

/**
 * @typedef {import('express').Request & { user: import('../models/User') }} RequestWithUser
 * @typedef {import('express').Response} Response
 */

function respondWithError(res, error) {
  if (error instanceof TorrentManager.TorrentError || error instanceof uploadPath.UploadError) {
    return res.status(error.statusCode).send(error.message)
  }
  Logger.error('[TorrentController] Request failed', error)
  return res.sendStatus(500)
}

const optionalString = (value) => (typeof value === 'string' && value.trim() ? value.trim() : null)

class TorrentController {
  constructor() {}

  /**
   * GET: /api/torrents
   *
   * @param {RequestWithUser} req
   * @param {Response} res
   */
  getAll(req, res) {
    res.json({ torrents: TorrentManager.getJobs() })
  }

  /**
   * POST: /api/torrents
   * JSON with `magnet`, or multipart with a `torrent` file. Also `library`, `folder`
   * and optional `title`, `author`, `series`.
   *
   * @param {RequestWithUser} req
   * @param {Response} res
   */
  async create(req, res) {
    const files = Object.values(req.files || {}).flat()
    try {
      const body = req.body || {}
      let source = optionalString(body.magnet)
      if (files.length) {
        if (files.length > 1 || files[0].size > MAX_TORRENT_FILE_BYTES) {
          return res.status(400).send('Invalid torrent file')
        }
        source = await fs.readFile(files[0].tempFilePath)
      } else if (!source?.startsWith('magnet:?')) {
        // The torrent client would also open URLs and server paths
        return res.status(400).send('A magnet link or .torrent file is required')
      }

      const libraryId = optionalString(body.library)
      const folderId = optionalString(body.folder)
      const library = libraryId && (await Database.libraryModel.findByIdWithFolders(libraryId))
      if (!library) return res.status(404).send('Library not found')
      if (!library.isBook) return res.status(400).send('Torrents can only be added to book libraries')
      const folder = library.libraryFolders.find((f) => f.id === folderId)
      if (!folder) return res.status(404).send('Folder not found')

      const torrent = await TorrentManager.add({
        source,
        library,
        folder,
        title: optionalString(body.title),
        author: optionalString(body.author),
        series: optionalString(body.series)
      })
      res.json(torrent)
    } catch (error) {
      respondWithError(res, error)
    } finally {
      for (const file of files) {
        await fs.remove(file.tempFilePath).catch(() => {})
      }
    }
  }

  /**
   * POST: /api/torrents/:id/retry
   * Retry moving a finished download into the library
   *
   * @param {RequestWithUser} req
   * @param {Response} res
   */
  async retry(req, res) {
    try {
      res.json(await TorrentManager.retry(req.params.id))
    } catch (error) {
      respondWithError(res, error)
    }
  }

  /**
   * DELETE: /api/torrents/:id
   *
   * @param {RequestWithUser} req
   * @param {Response} res
   */
  async delete(req, res) {
    try {
      await TorrentManager.cancel(req.params.id)
      res.sendStatus(200)
    } catch (error) {
      respondWithError(res, error)
    }
  }

  /**
   * @param {RequestWithUser} req
   * @param {Response} res
   * @param {import('express').NextFunction} next
   */
  middleware(req, res, next) {
    if (!req.user.isAdminOrUp) {
      Logger.warn(`[TorrentController] Non-admin user "${req.user.username}" attempted to use torrents`)
      return res.sendStatus(403)
    }
    next()
  }
}
module.exports = new TorrentController()
