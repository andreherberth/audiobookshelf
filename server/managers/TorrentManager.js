const Path = require('path')
const nodeFs = require('fs')
const { pipeline } = require('stream/promises')
const uuidv4 = require('uuid').v4

const fs = require('../libs/fsExtra')
const Logger = require('../Logger')
const Database = require('../Database')
const Watcher = require('../Watcher')
const TaskManager = require('./TaskManager')
const SocketAuthority = require('../SocketAuthority')
const LibraryScanner = require('../scanner/LibraryScanner')
const globals = require('../utils/globals')
const uploadPath = require('../utils/uploadPath')
const { sanitizeFilename, filePathToPOSIX, isStrictSubPath } = require('../utils/fileUtils')

const UUID_REGEX = /^[0-9a-f]{8}-[0-9a-f]{4}-4[0-9a-f]{3}-[89ab][0-9a-f]{3}-[0-9a-f]{12}$/
const PROGRESS_INTERVAL_MS = 2000
const SUPPORTED_EXTENSIONS = new Set([...globals.SupportedAudioTypes, ...globals.SupportedEbookTypes, ...globals.SupportedImageTypes, ...globals.TextFileTypes, ...globals.MetadataFileTypes, 'cue'])
const MEDIA_EXTENSIONS = new Set([...globals.SupportedAudioTypes, ...globals.SupportedEbookTypes])

const getExtension = (filePath) => Path.extname(filePath).slice(1).toLowerCase()

/** An error whose message is safe to show the user */
class TorrentError extends Error {
  constructor(message, statusCode = 400) {
    super(message)
    this.name = 'TorrentError'
    this.statusCode = statusCode
  }
}

/**
 * @typedef TorrentJob
 * @property {string} id
 * @property {'metadata'|'downloading'|'moving'|'failed'} status
 * @property {string} libraryId
 * @property {string} folderId
 * @property {string} folderPath
 * @property {string|null} title
 * @property {string|null} author
 * @property {string|null} series
 * @property {string} name
 * @property {string|null} infoHash
 * @property {number} size
 * @property {string|null} error
 * @property {boolean} canRetry
 */

/**
 * Downloads a book from a torrent into a staging directory, then moves it into a library folder.
 * The staging directory is local scratch space: it is emptied when a job ends and on startup.
 */
class TorrentManager {
  constructor() {
    /** @type {TorrentJob[]} */
    this.jobs = []
    this.client = null
    this.progressTimer = null
  }

  get stagingPath() {
    return Path.resolve(process.env.TORRENT_STAGING_PATH || Path.join(global.MetadataPath, 'torrents'))
  }

  /** Jobs are not persisted, so anything left in staging is from a previous run */
  async init() {
    let names = []
    try {
      names = await fs.readdir(this.stagingPath)
    } catch (error) {
      if (error.code !== 'ENOENT') Logger.error(`[TorrentManager] Failed to read staging directory`, error)
      return
    }
    for (const name of names.filter((n) => UUID_REGEX.test(n))) {
      Logger.info(`[TorrentManager] Removing leftover download "${name}"`)
      await this.removeStaging(name)
    }
  }

  async getClient() {
    if (!this.client) {
      // webtorrent is an ES module with top-level await, so it can't be required.
      // TypeScript compiles import() to require() for CommonJS, so hide it.
      const { default: WebTorrent } = await new Function('return import("webtorrent")')()
      if (!this.client) {
        this.client = new WebTorrent({ utp: false })
        this.client.on('error', (error) => Logger.error('[TorrentManager] Client error', error))
      }
    }
    return this.client
  }

  close() {
    clearInterval(this.progressTimer)
    this.progressTimer = null
    const client = this.client
    this.client = null
    if (!client) return Promise.resolve()
    return new Promise((resolve) => client.destroy(() => resolve()))
  }

  toJSON(job) {
    const torrent = job.torrent
    let progress = 0
    if (job.status === 'moving' || job.canRetry) progress = 1
    else if (job.status === 'downloading' && torrent) progress = torrent.progress
    const isDownloading = job.status === 'downloading' && !!torrent
    return {
      id: job.id,
      status: job.status,
      libraryId: job.libraryId,
      folderId: job.folderId,
      title: job.title,
      author: job.author,
      series: job.series,
      name: job.name,
      size: job.size,
      progress,
      downloadSpeed: isDownloading ? torrent.downloadSpeed : 0,
      numPeers: torrent && !torrent.destroyed ? torrent.numPeers : 0,
      error: job.error,
      canRetry: job.canRetry
    }
  }

  getJobs() {
    return this.jobs.map((job) => this.toJSON(job))
  }

  emit(job) {
    SocketAuthority.adminEmitter('torrent_update', this.toJSON(job))
  }

  startProgressTimer() {
    if (this.progressTimer) return
    this.progressTimer = setInterval(() => {
      const active = this.jobs.filter((job) => job.status === 'metadata' || job.status === 'downloading')
      if (!active.length) {
        clearInterval(this.progressTimer)
        this.progressTimer = null
        return
      }
      active.forEach((job) => this.emit(job))
    }, PROGRESS_INTERVAL_MS)
    this.progressTimer.unref?.()
  }

  /**
   * Destination directory, laid out like an upload: folder/author/series/title
   *
   * @param {TorrentJob} job
   * @param {string} title
   */
  getOutputDirectory(job, title) {
    const sanitizedTitle = sanitizeFilename(title)
    if (!sanitizedTitle) throw new TorrentError('Invalid title')
    const parents = [job.author, job.series].map((part) => part && sanitizeFilename(part)).filter(Boolean)
    return Path.join(job.folderPath, ...parents, sanitizedTitle)
  }

  /**
   * @param {TorrentJob} job
   * @param {string} title
   */
  async assertDestinationFree(job, title) {
    const outputDirectory = this.getOutputDirectory(job, title)
    if (await fs.pathExists(outputDirectory)) {
      throw new TorrentError('A book already exists at this destination', 409)
    }
    await uploadPath.assertUploadDestination(job.folderPath, outputDirectory, [])
    return outputDirectory
  }

  /**
   * Stops a move when the library folder is not on a FUSE mount, such as when rclone is down,
   * so files are not written to the server disk underneath.
   * Enabled with TORRENT_REQUIRE_FUSE_MOUNT=1
   *
   * @param {string} folderPath
   */
  async assertMounted(folderPath) {
    let realPath
    try {
      realPath = await nodeFs.promises.realpath(folderPath)
      await nodeFs.promises.readdir(realPath)
    } catch (error) {
      Logger.error(`[TorrentManager] Library folder is not accessible "${folderPath}"`, error)
      throw new TorrentError('Library folder is not accessible', 503)
    }
    if (process.env.TORRENT_REQUIRE_FUSE_MOUNT !== '1') return

    const mounts = await nodeFs.promises.readFile('/proc/self/mounts', 'utf8')
    let best = null
    for (const line of mounts.split('\n')) {
      const [, target, type] = line.split(' ')
      if (!target) continue
      const mountPoint = target.replace(/\\040/g, ' ')
      const contains = mountPoint === '/' || realPath === mountPoint || realPath.startsWith(mountPoint + '/')
      // Later entries are mounted over earlier ones
      if (contains && (!best || mountPoint.length >= best.mountPoint.length)) best = { mountPoint, type }
    }
    if (!best?.type.startsWith('fuse')) {
      throw new TorrentError('Library folder is not on a mounted remote drive', 503)
    }
  }

  /**
   * @param {Object} options
   * @param {string|Buffer} options.source magnet link or contents of a .torrent file
   * @param {import('../models/Library')} options.library
   * @param {import('../models/LibraryFolder')} options.folder
   * @param {string|null} options.title defaults to the torrent name
   * @param {string|null} options.author
   * @param {string|null} options.series
   */
  async add({ source, library, folder, title, author, series }) {
    /** @type {TorrentJob} */
    const job = {
      id: uuidv4(),
      status: 'metadata',
      libraryId: library.id,
      folderId: folder.id,
      folderPath: folder.path,
      title,
      author,
      series,
      name: title || 'Torrent',
      size: 0,
      error: null,
      canRetry: false
    }
    if (title) await this.assertDestinationFree(job, title)

    const client = await this.getClient()
    const staging = Path.join(this.stagingPath, job.id)
    await fs.ensureDir(staging)

    job.task = TaskManager.createAndAddTask('download-torrent', { text: `Downloading torrent "${job.name}"`, key: 'MessageTaskDownloadingTorrent', subs: [job.name] }, null, true, { libraryId: library.id, torrentId: job.id }, () => false)
    this.jobs.push(job)

    try {
      job.torrent = client.add(source, { path: staging })
    } catch (error) {
      Logger.error('[TorrentManager] Failed to add torrent', error)
      await this.fail(job, new TorrentError('Invalid torrent'))
      throw new TorrentError('Invalid torrent')
    }
    job.torrent.on('error', (error) => this.fail(job, error))
    job.torrent.on('metadata', () => this.onMetadata(job).catch((error) => this.fail(job, error)))
    job.torrent.on('done', () => this.onDownloaded(job).catch((error) => this.fail(job, error)))

    this.startProgressTimer()
    this.emit(job)
    return this.toJSON(job)
  }

  /** @param {TorrentJob} job */
  async onMetadata(job) {
    const torrent = job.torrent
    job.name = torrent.name
    job.size = torrent.length
    job.status = 'downloading'
    this.emit(job)

    if (!torrent.files.some((file) => MEDIA_EXTENSIONS.has(getExtension(file.name)))) {
      throw new TorrentError('Torrent has no audio or ebook files')
    }
    await this.assertDestinationFree(job, job.title || job.name)

    // The disk holds the staged download and, until uploaded, the remote drive cache
    const stats = await nodeFs.promises.statfs(this.stagingPath)
    if (stats.bavail * stats.bsize < torrent.length * 2) {
      throw new TorrentError('Not enough free disk space on the server')
    }
  }

  /** @param {TorrentJob} job */
  async onDownloaded(job) {
    if (job.status === 'failed' || !this.jobs.includes(job)) return
    const torrent = job.torrent
    const staging = Path.join(this.stagingPath, job.id)

    // Paths relative to the torrent's own root folder, if it has one
    job.files = torrent.files
      .filter((file) => SUPPORTED_EXTENSIONS.has(getExtension(file.name)))
      .map((file) => {
        const parts = file.path.split(/[\\/]/).filter(Boolean)
        if (parts.length > 1 && torrent.files.length > 1) parts.shift()
        return { sourcePath: Path.join(staging, file.path), parts: parts.map((part) => sanitizeFilename(part)).filter(Boolean) }
      })
    job.name = torrent.name
    job.status = 'moving'
    this.emit(job)

    // Stop seeding. Downloaded files are kept.
    await new Promise((resolve) => torrent.destroy({}, resolve))
    await this.moveToLibrary(job)
  }

  /** @param {TorrentJob} job */
  async moveToLibrary(job) {
    job.status = 'moving'
    job.error = null
    job.canRetry = false
    this.emit(job)

    let outputDirectory = null
    let firstCreated = null
    const written = []
    try {
      await this.assertMounted(job.folderPath)
      outputDirectory = await this.assertDestinationFree(job, job.title || job.name)
      Watcher.addIgnoreDir(outputDirectory)
      firstCreated = await uploadPath.createUploadDirectory(outputDirectory)

      for (const file of job.files) {
        if (job.cancelled) throw new TorrentError('Cancelled')
        const targetPath = Path.join(outputDirectory, ...file.parts)
        if (!isStrictSubPath(outputDirectory, targetPath)) throw new TorrentError('Torrent has an invalid file path')
        await fs.ensureDir(Path.dirname(targetPath))
        // Stream instead of copyFile, which can fail setting permissions on remote drives
        await pipeline(nodeFs.createReadStream(file.sourcePath), nodeFs.createWriteStream(targetPath, { flags: 'wx' }))
        const [sourceStat, targetStat] = await Promise.all([nodeFs.promises.stat(file.sourcePath), nodeFs.promises.stat(targetPath)])
        if (sourceStat.size !== targetStat.size) throw new Error(`Size mismatch after copying "${targetPath}"`)
        written.push(targetPath)
      }
      await this.assertMounted(job.folderPath)
    } catch (error) {
      if (outputDirectory) {
        // Only remove the directory if this call created it
        if (error.body?.code !== uploadPath.UPLOAD_ERROR_CODE.pathExists && error.statusCode !== 409) {
          await fs.emptyDir(outputDirectory).catch(() => {})
          await uploadPath.rollbackFailedUpload(outputDirectory, firstCreated, true, [])
        }
        Watcher.removeIgnoreDir(outputDirectory)
      }
      if (job.cancelled) return this.remove(job)
      // Keep the download so the move can be retried
      job.canRetry = true
      return this.fail(job, error)
    }

    await this.scan(job, written)
    Watcher.removeIgnoreDir(outputDirectory)
    job.task.setFinished()
    TaskManager.taskFinished(job.task)
    await this.remove(job)
  }

  /**
   * Add the new files to the library without relying on the folder watcher
   *
   * @param {TorrentJob} job
   * @param {string[]} paths
   */
  async scan(job, paths) {
    const folderPath = filePathToPOSIX(job.folderPath)
    const fileUpdates = paths.map((path) => {
      const posixPath = filePathToPOSIX(path)
      return { path: posixPath, relPath: posixPath.replace(folderPath, ''), folderId: job.folderId, libraryId: job.libraryId, type: 'added' }
    })
    const scanTask = TaskManager.createAndAddTask('watcher-scan', { text: `Scanning "${job.name}"`, key: 'MessageTaskScanningFileChanges', subs: [job.name] }, null, true, { libraryId: job.libraryId })
    try {
      await LibraryScanner.scanFilesChanged(fileUpdates, scanTask)
    } catch (error) {
      Logger.error(`[TorrentManager] Scan failed for "${job.name}"`, error)
      scanTask.setFailed({ text: 'Scan failed' })
      TaskManager.taskFinished(scanTask)
    }
  }

  /**
   * @param {TorrentJob} job
   * @param {Error} error
   */
  async fail(job, error) {
    if (!this.jobs.includes(job) || (job.status === 'failed' && !job.canRetry)) return
    Logger.error(`[TorrentManager] "${job.name}" failed`, error)
    const isSafe = error instanceof TorrentError || error instanceof uploadPath.UploadError
    job.status = 'failed'
    job.error = isSafe ? error.message : 'Download failed. See the server log.'

    if (!job.task.isFinished) {
      job.task.setFailed({ text: job.error })
      TaskManager.taskFinished(job.task)
    }
    if (!job.canRetry) {
      if (job.torrent && !job.torrent.destroyed) await new Promise((resolve) => job.torrent.destroy({}, resolve))
      await this.removeStaging(job.id)
    }
    this.emit(job)
  }

  /** @param {string} id */
  async retry(id) {
    const job = this.jobs.find((j) => j.id === id)
    if (!job) throw new TorrentError('Download not found', 404)
    if (!job.canRetry) throw new TorrentError('This download cannot be retried', 409)
    job.task = TaskManager.createAndAddTask('download-torrent', { text: `Moving torrent "${job.name}"`, key: 'MessageTaskDownloadingTorrent', subs: [job.name] }, null, true, { libraryId: job.libraryId, torrentId: job.id }, () => false)
    this.moveToLibrary(job).catch((error) => this.fail(job, error))
    return this.toJSON(job)
  }

  /**
   * Cancel an active download, or dismiss a failed one
   *
   * @param {string} id
   */
  async cancel(id) {
    const job = this.jobs.find((j) => j.id === id)
    if (!job) throw new TorrentError('Download not found', 404)
    // The move loop removes the job once the file being copied is done
    if (job.status === 'moving') {
      job.cancelled = true
      return
    }
    await this.remove(job)
  }

  /** @param {TorrentJob} job */
  async remove(job) {
    this.jobs = this.jobs.filter((j) => j !== job)
    if (job.torrent && !job.torrent.destroyed) await new Promise((resolve) => job.torrent.destroy({}, resolve))
    await this.removeStaging(job.id)
    if (!job.task.isFinished) {
      job.task.setFinished()
      TaskManager.taskFinished(job.task)
    }
    SocketAuthority.adminEmitter('torrent_removed', { id: job.id })
  }

  /** @param {string} id */
  async removeStaging(id) {
    await fs.remove(Path.join(this.stagingPath, id)).catch((error) => Logger.error(`[TorrentManager] Failed to remove staging for "${id}"`, error))
  }
}
module.exports = new TorrentManager()
module.exports.TorrentError = TorrentError
