// webdav-mount: mount a WebDAV share as a disk on macOS via a user-space NFSv3 server.
//
// Architecture (same idea as FUSE-T, built from open-source parts):
//
//	WebDAV (HTTPS) <--HTTP--> [webdav-mount: WebDAV client + user-space NFSv3 server]
//	                                    ^ NFSv3 over loopback
//	                                    |
//	                              mount_nfs -> mountpoint
//
// Design: a local mirror cache (default ~/.webdav-mount/cache) mirrors the WebDAV tree.
//   - Reads: lazily fetch directory listings (PROPFIND) and file contents (GET)
//     into the cache, then serve NFS from real local files (reliable seek/random read).
//   - Writes: go to the local cache (fast); pushed back to WebDAV via PUT on
//     file close and by a periodic sync loop.
package main

import (
	"crypto/tls"
	"flag"
	"fmt"
	"io"
	"io/fs"
	"log"
	"net"
	"net/http"
	"os"
	"os/exec"
	"os/signal"
	"path"
	"path/filepath"
	"sort"
	"strings"
	"sync"
	"syscall"
	"time"

	"github.com/go-git/go-billy/v5"
	"github.com/studio-b12/gowebdav"
	"github.com/willscott/go-nfs"
	nfshelpers "github.com/willscott/go-nfs/helpers"
)

var debug bool

func dprintf(f string, a ...interface{}) {
	if debug {
		log.Printf("[dbg] "+f, a...)
	}
}

// mirrorFS implements billy.Filesystem backed by a local cache mirrored from WebDAV.
type mirrorFS struct {
	client    *gowebdav.Client
	root      string
	cache     string
	metaDir   string // dirty markers live OUTSIDE the exported cache tree
	mu        sync.Mutex
	listMu    sync.Mutex           // serializes listDir (low-frequency; prevents map races)
	loaded    map[string]bool      // dirs whose listing has been fetched
	listedAt  map[string]time.Time // when a dir was last listed from remote (TTL refresh)
	dirTTL    time.Duration        // 0 disables refresh
	sizeHint  map[string]int64     // remote size for unfetched placeholders
	pending   map[string]bool      // true = local sparse placeholder, content NOT downloaded yet
	dirty     map[string]time.Time // path -> last modification time (unsynced)
	uploading map[string]bool
	stop      chan struct{}
	onGone    func() // called once when the remote root is gone (404)
	goneOnce  sync.Once
}

// checkGone inspects a WebDAV error. If it is a 404, it verifies whether the
// remote ROOT is also gone (the whole share renamed/deleted). In that case it
// fires onGone exactly once. A 404 on a child (file deleted) does NOT trigger.
func (f *mirrorFS) checkGone(err error) {
	if err == nil || !gowebdav.IsErrNotFound(err) || f.onGone == nil {
		return
	}
	go func() {
		// Confirm by STAT-ing the export root. If it also 404s, the share is gone.
		if _, e := f.client.Stat(f.remote("/")); gowebdav.IsErrNotFound(e) {
			f.goneOnce.Do(f.onGone)
		}
	}()
}

func newMirrorFS(client *gowebdav.Client, root, cache string, dirTTL time.Duration) *mirrorFS {
	os.MkdirAll(cache, 0755)
	// Meta dir is a SIBLING of the cache root (outside the exported tree), so
	// dirty markers are never exposed through the mounted volume.
	metaDir := filepath.Join(filepath.Dir(cache), "."+filepath.Base(cache)+"-meta")
	os.MkdirAll(metaDir, 0755)
	f := &mirrorFS{
		client: client, root: root, cache: cache, metaDir: metaDir,
		loaded: map[string]bool{}, listedAt: map[string]time.Time{}, dirTTL: dirTTL,
		sizeHint: map[string]int64{},
		pending:  map[string]bool{},
		dirty:    map[string]time.Time{}, uploading: map[string]bool{},
		stop: make(chan struct{}),
	}
	// Clean leftovers from old versions: partial downloads and .dirty markers
	// that used to sit inside the cache tree (and leaked into the mount).
	filepath.Walk(cache, func(p string, info os.FileInfo, err error) error {
		if err != nil || info == nil || info.IsDir() {
			return nil
		}
		if strings.HasSuffix(p, ".davtmp") || strings.HasSuffix(p, ".dirty") {
			os.Remove(p)
		} else if isJunk(info.Name()) {
			os.Remove(p)
		}
		return nil
	})
	// Recover dirty state from the external meta dir.
	filepath.Walk(metaDir, func(p string, info os.FileInfo, err error) error {
		if err != nil || info == nil || info.IsDir() || !strings.HasSuffix(p, ".dirty") {
			return nil
		}
		rel := strings.TrimPrefix(filepath.ToSlash(strings.TrimPrefix(p, metaDir)), "/")
		v := strings.TrimSuffix(rel, ".dirty")
		f.dirty[key(v)] = time.Now() // re-sync on startup; safe to re-PUT
		return nil
	})
	return f
}

// metaPath maps a virtual path to its dirty-marker file in the external meta dir.
func (f *mirrorFS) metaPath(v string) string {
	rel := filepath.FromSlash(strings.TrimPrefix(key(v), "/"))
	return filepath.Join(f.metaDir, rel+".dirty")
}

// markDirty records a write in memory plus a crash-survivable marker kept
// OUTSIDE the exported cache tree. macOS junk files are ignored entirely.
func (f *mirrorFS) markDirty(v string, t time.Time) {
	v = key(v)
	if isJunk(path.Base(v)) {
		return
	}
	f.mu.Lock()
	f.dirty[v] = t
	f.mu.Unlock()
	mp := f.metaPath(v)
	os.MkdirAll(filepath.Dir(mp), 0755)
	if err := os.WriteFile(mp, []byte(t.Format(time.RFC3339Nano)), 0644); err != nil {
		dprintf("markDirty sidecar %q: %v", v, err)
	}
}
func (f *mirrorFS) clearDirty(v string) {
	v = key(v)
	f.mu.Lock()
	delete(f.dirty, v)
	f.mu.Unlock()
	os.Remove(f.metaPath(v))
}

// noReaddirCache wraps CachingHandler but disables its READDIR verifier cache.
// go-nfs otherwise serves READDIR from an in-memory verifier cache without ever
// calling our ReadDir, so the TTL refresh logic would never run. Keeping the
// embedded CachingHandler preserves file-handle caching; only the directory
// listing verifier is neutralized.
type noReaddirCache struct {
	*nfshelpers.CachingHandler
}

func (n *noReaddirCache) VerifierFor(path string, contents []fs.FileInfo) uint64     { return 0 }
func (n *noReaddirCache) DataForVerifier(path string, verifier uint64) []fs.FileInfo { return nil }

// xmlEscape escapes a string for embedding in an XML plist element.
func xmlEscape(s string) string {
	r := strings.NewReplacer("&", "&amp;", "<", "&lt;", ">", "&gt;", "\"", "&quot;", "'", "&apos;")
	return r.Replace(s)
}

// isJunk reports macOS/Windows metadata files that should never be mirrored,
// uploaded, or shown. Finder creates these automatically when browsing a volume.
func isJunk(name string) bool {
	if name == ".DS_Store" || name == ".localized" || name == "Thumbs.db" || name == "desktop.ini" {
		return true
	}
	if strings.HasPrefix(name, "._") { // AppleDouble resource forks
		return true
	}
	if len(name) == 5 && strings.HasPrefix(name, "Icon") && name[4] == 13 { // Icon\r
		return true
	}
	return false
}

// key normalizes any virtual path to a single canonical form used as map key.
func key(v string) string {
	v = strings.TrimPrefix(v, "/")
	if v == "" || v == "." {
		return "/"
	}
	return "/" + v
}

func (f *mirrorFS) local(v string) string {
	v = strings.TrimPrefix(v, "/")
	if v == "" {
		return f.cache
	}
	return filepath.Join(f.cache, filepath.FromSlash(v))
}
func (f *mirrorFS) remote(v string) string {
	v = strings.TrimPrefix(v, "/")
	if v == "" {
		return f.root
	}
	return strings.TrimSuffix(f.root, "/") + "/" + v
}

// listDir lists a remote directory and reconciles the local mirror with it.
// On first call it builds placeholders; on TTL expiry it re-lists and applies
// an incremental diff so changes made by OTHER devices become visible:
//   - remote new       -> create sparse placeholder
//   - remote deleted   -> remove local entry (never remove dirty files)
//   - remote changed   -> refresh size/mtime; re-mark downloaded content stale
//
// It does NOT trigger further prefetch of child directories.
func (f *mirrorFS) listDir(v string) error {
	f.listMu.Lock()
	defer f.listMu.Unlock()
	v = key(v)
	f.mu.Lock()
	if f.loaded[v] {
		// Already listed. Refresh only if TTL expired.
		if f.dirTTL <= 0 || (f.loaded[v] && time.Since(f.listedAt[v]) < f.dirTTL) {
			f.mu.Unlock()
			return nil
		}
	}
	f.mu.Unlock()

	entries, err := f.client.ReadDir(f.remote(v))
	if err != nil {
		f.checkGone(err)
		return err
	}

	// Build the set of names the remote currently has (junk filtered).
	remote := map[string]os.FileInfo{}
	var subdirs []string
	for _, e := range entries {
		if isJunk(e.Name()) {
			continue
		}
		remote[e.Name()] = e
		if e.IsDir() {
			subdirs = append(subdirs, key(path.Join(v, e.Name())))
		}
	}

	// Sync the directory's OWN mtime from remote. macOS NFS client caches
	// READDIR results and only re-issues them when the directory mtime changes.
	// Without this, remote additions by other devices are invisible: the local
	// placeholder dir keeps a stale mtime, so the client never asks again.
	if di, e := f.client.Stat(f.remote(v)); e == nil {
		os.Chtimes(f.local(v), di.ModTime(), di.ModTime())
	}

	wasLoaded := f.loaded[v]
	f.mu.Lock()
	f.loaded[v] = true
	f.listedAt[v] = time.Now()
	f.mu.Unlock()

	// Reconcile local entries against remote.
	localEntries, _ := os.ReadDir(f.local(v))
	localNames := map[string]bool{}
	for _, le := range localEntries {
		if isJunk(le.Name()) {
			continue
		}
		localNames[le.Name()] = true
		re, exists := remote[le.Name()]
		child := key(path.Join(v, le.Name()))
		lp := f.local(child)
		if !exists {
			// Remote deleted it. Do not delete locally-modified files.
			f.mu.Lock()
			dirty := false
			if _, ok := f.dirty[child]; ok {
				dirty = true
			}
			f.mu.Unlock()
			if !dirty && !wasLoaded {
				// only remove on a refresh pass; on first load local dirs are
				// ours from warmup, so keep conservative behavior there too
				os.RemoveAll(lp)
			} else if !dirty && wasLoaded {
				os.RemoveAll(lp)
			}
			continue
		}
		// Directory vs file type change -> replace local entry.
		if re.IsDir() != le.IsDir() {
			os.RemoveAll(lp)
			if re.IsDir() {
				os.MkdirAll(lp, 0755)
			} else {
				sp, _ := os.Create(lp)
				if sp != nil {
					sp.Truncate(re.Size())
					sp.Close()
					os.Chtimes(lp, re.ModTime(), re.ModTime())
				}
			}
			continue
		}
		if re.IsDir() {
			continue
		}
		// File: check if remote metadata differs from what we have cached.
		f.mu.Lock()
		hint, hasHint := f.sizeHint[child]
		_, dirty := f.dirty[child]
		f.mu.Unlock()
		changed := !hasHint || hint != re.Size()
		if !changed {
			// compare mtime (remote modtime vs local placeholder mtime)
			if li, e := os.Stat(lp); e == nil && !li.ModTime().Equal(re.ModTime()) {
				changed = true
			}
		}
		if changed && !dirty {
			// Remote file changed. If we had downloaded it, discard local
			// content and re-mark as pending so next read re-fetches.
			os.Remove(lp)
			sp, e := os.Create(lp)
			if e == nil {
				sp.Truncate(re.Size())
				sp.Close()
				os.Chtimes(lp, re.ModTime(), re.ModTime())
			}
			f.mu.Lock()
			f.sizeHint[child] = re.Size()
			f.pending[child] = true
			f.mu.Unlock()
		}
	}
	// Create placeholders for remote entries missing locally.
	for name, e := range remote {
		if localNames[name] {
			continue
		}
		child := key(path.Join(v, name))
		lp := f.local(child)
		if e.IsDir() {
			os.MkdirAll(lp, 0755)
			f.mu.Lock()
			f.loaded[child] = false // exists, content not listed yet
			f.mu.Unlock()
		} else {
			os.MkdirAll(filepath.Dir(lp), 0755)
			sp, err := os.Create(lp)
			if err == nil {
				sp.Truncate(e.Size())
				sp.Close()
				os.Chtimes(lp, e.ModTime(), e.ModTime())
			}
			f.mu.Lock()
			f.sizeHint[child] = e.Size()
			f.pending[child] = true
			f.mu.Unlock()
		}
	}
	return nil
}

// fetchDir lists a directory and asynchronously prefetches its direct children
// (one level, bounded) so stepping into a sibling folder is instant, without
// recursively walking the entire tree.
func (f *mirrorFS) fetchDir(v string) error {
	if err := f.listDir(v); err != nil {
		return err
	}
	v = key(v)
	// Collect child dirs from the local placeholders created by listDir.
	entries, err := os.ReadDir(f.local(v))
	if err != nil {
		return nil
	}
	var subdirs []string
	for _, e := range entries {
		if e.IsDir() {
			subdirs = append(subdirs, key(path.Join(v, e.Name())))
		}
	}
	if len(subdirs) == 0 {
		return nil
	}
	go func() {
		sem := make(chan struct{}, 8)
		var wg sync.WaitGroup
		for _, d := range subdirs {
			f.mu.Lock()
			done := f.loaded[d]
			f.mu.Unlock()
			if done {
				continue
			}
			sem <- struct{}{}
			wg.Add(1)
			go func(d string) {
				defer wg.Done()
				defer func() { <-sem }()
				f.listDir(d) // one level only: no further prefetch
			}(d)
		}
		wg.Wait()
	}()
	return nil
}

// fetchFile downloads the full remote file into the cache via a STREAM, so
// peak memory stays bounded (a 100MB file must not allocate 100MB+ in RAM).
func (f *mirrorFS) fetchFile(v string) error {
	lp := f.local(v)
	tmp := lp + ".davtmp"
	stream, err := f.client.ReadStream(f.remote(v))
	if err != nil {
		f.checkGone(err)
		return err
	}
	defer stream.Close()
	out, err := os.Create(tmp)
	if err != nil {
		return err
	}
	buf := make([]byte, 256*1024)
	if _, err := io.CopyBuffer(out, stream, buf); err != nil {
		out.Close()
		os.Remove(tmp)
		return err
	}
	if err := out.Close(); err != nil {
		os.Remove(tmp)
		return err
	}
	if err := os.Rename(tmp, lp); err != nil {
		return err
	}
	f.mu.Lock()
	delete(f.pending, v) // content now local
	f.mu.Unlock()
	return nil
}

// pushFile uploads a dirty local file to WebDAV.
func (f *mirrorFS) pushFile(v string) error {
	f.mu.Lock()
	if _, ok := f.dirty[v]; !ok {
		f.mu.Unlock()
		return nil
	}
	if f.uploading[v] {
		f.mu.Unlock()
		return nil
	}
	f.uploading[v] = true
	before := f.dirty[v] // snapshot; if it changes during PUT, re-sync needed
	f.mu.Unlock()
	defer func() { f.mu.Lock(); delete(f.uploading, v); f.mu.Unlock() }()
	// Never upload macOS junk; just drop the marker.
	if isJunk(path.Base(v)) {
		f.clearDirty(v)
		return nil
	}
	// A directory cannot be PUT as a file. Finder metadata writes can mark a
	// directory dirty; skip it so the marker does not get stuck forever.
	if info, err := os.Stat(f.local(v)); err == nil && info.IsDir() {
		f.clearDirty(v)
		return nil
	}
	data, err := os.ReadFile(f.local(v))
	if err != nil {
		return err
	}
	if err := f.client.Write(f.remote(v), data, 0644); err != nil {
		f.checkGone(err)
		log.Printf("pushFile %q failed: %v", v, err)
		return err
	}
	f.mu.Lock()
	// Only clear dirty if it wasn't re-marked during the PUT. Otherwise the
	// newer local change would be lost (classic lost-update race).
	cur, ok := f.dirty[v]
	clear := ok && cur.Equal(before)
	f.mu.Unlock()
	if clear {
		f.clearDirty(v)
	}
	return nil
}

// warmup pre-lists the directory tree in the background so Finder's automatic
// scan (which walks every folder of a newly mounted volume) hits the local
// cache instead of issuing hundreds of serial PROPFINDs that stall the UI.
// Only directory metadata is fetched; file CONTENT stays on-demand.
func (f *mirrorFS) warmup(maxDepth int) {
	current := []string{"/"}
	for depth := 0; depth < maxDepth && len(current) > 0; depth++ {
		var next []string
		var mu sync.Mutex
		var wg sync.WaitGroup
		sem := make(chan struct{}, 8) // cap concurrent PROPFINDs
		for _, v := range current {
			f.mu.Lock()
			loaded := f.loaded[v]
			f.mu.Unlock()
			if loaded {
				continue
			}
			select {
			case <-f.stop:
				return
			default:
			}
			sem <- struct{}{}
			wg.Add(1)
			go func(v string) {
				defer wg.Done()
				defer func() { <-sem }()
				if err := f.fetchDir(v); err != nil {
					return
				}
				entries, err := os.ReadDir(f.local(v))
				if err != nil {
					return
				}
				for _, e := range entries {
					if e.IsDir() {
						mu.Lock()
						next = append(next, key(path.Join(v, e.Name())))
						mu.Unlock()
					}
				}
			}(v)
		}
		wg.Wait()
		current = next
	}
}

func (f *mirrorFS) syncLoop() {
	t := time.NewTicker(1 * time.Second)
	defer t.Stop()
	for {
		select {
		case <-t.C:
			f.mu.Lock()
			var paths []string
			for p, mt := range f.dirty {
				if time.Since(mt) >= 1500*time.Millisecond { // quiet period
					paths = append(paths, p)
				}
			}
			f.mu.Unlock()
			for _, p := range paths {
				f.pushFile(p)
			}
		case <-f.stop:
			return
		}
	}
}

func (f *mirrorFS) syncAll() {
	f.mu.Lock()
	paths := make([]string, 0, len(f.dirty))
	for p := range f.dirty {
		paths = append(paths, p)
	}
	f.mu.Unlock()
	for _, p := range paths {
		if err := f.pushFile(p); err != nil {
			log.Printf("final sync %q: %v", p, err)
		}
	}
}

// ---------- billy.Filesystem ----------

func (f *mirrorFS) Create(v string) (billy.File, error) {
	v = key(v)
	lp := f.local(v)
	os.MkdirAll(filepath.Dir(lp), 0755)
	file, err := os.Create(lp)
	if err != nil {
		return nil, err
	}
	// Mark dirty; the quiet-period sync loop collapses the create + subsequent
	// writes into a single final PUT, so no race with partial content.
	f.markDirty(v, time.Now())
	return &mFile{File: file, fs: f, v: v}, nil
}

func (f *mirrorFS) Open(v string) (billy.File, error) { return f.OpenFile(v, os.O_RDONLY, 0) }

func (f *mirrorFS) OpenFile(v string, flag int, perm os.FileMode) (billy.File, error) {
	v = key(v)
	parent := path.Dir(v)
	if parent != "/" {
		f.mu.Lock()
		loaded := f.loaded[parent]
		f.mu.Unlock()
		if !loaded {
			f.fetchDir(parent)
		}
	}
	lp := f.local(v)
	os.MkdirAll(filepath.Dir(lp), 0755)
	// Keep the ORIGINAL flag for read/write detection; masking below must not
	// turn O_RDONLY into O_CREATE (that would falsely mark reads as writes).
	origFlag := flag
	// Only read opens need a remote probe (to build a sparse placeholder).
	// For write opens, a remote STAT per new file would add one full RTT to
	// every create — writes are local-first and synced asynchronously anyway.
	if origFlag == os.O_RDONLY {
		if _, err := os.Lstat(lp); os.IsNotExist(err) {
			rinfo, serr := f.client.Stat(f.remote(v))
			if serr != nil {
				f.checkGone(serr)
			}
			if serr == nil && !rinfo.IsDir() {
				sp, _ := os.Create(lp)
				if sp != nil {
					sp.Truncate(rinfo.Size())
					sp.Close()
					os.Chtimes(lp, rinfo.ModTime(), rinfo.ModTime())
				}
				f.mu.Lock()
				f.sizeHint[v] = rinfo.Size()
				f.pending[v] = true
				f.mu.Unlock()
			}
		}
	}
	// go-nfs CREATE passes O_EXCL (exclusive create). Our local file is a
	// mirror that already exists; honoring O_EXCL would fail every overwrite
	// with EEXIST. Strip it and add O_CREATE only for actual write opens.
	openFlag := flag &^ os.O_EXCL
	if origFlag != os.O_RDONLY {
		openFlag |= os.O_CREATE
	}
	file, err := os.OpenFile(lp, openFlag, perm)
	if err != nil {
		return nil, err
	}
	if origFlag != os.O_RDONLY {
		// Opening for write: materialize content first (so a partial write
		// doesn't corrupt a sparse placeholder), then mark dirty.
		f.mu.Lock()
		pending := f.pending[v]
		f.mu.Unlock()
		if pending {
			if err := f.fetchFile(v); err != nil {
				file.Close()
				return nil, err
			}
			// reopen on the now-complete file
			file.Close()
			file, err = os.OpenFile(lp, openFlag, perm)
			if err != nil {
				return nil, err
			}
		}
		f.markDirty(v, time.Now())
	}
	// Read path does NOT download here. mFile.ReadAt downloads on first real read.
	return &mFile{File: file, fs: f, v: v}, nil
}

func (f *mirrorFS) Stat(v string) (os.FileInfo, error) {
	v = key(v)
	lp := f.local(v)
	if st, err := os.Stat(lp); err == nil {
		return st, nil
	}
	parent := path.Dir(v)
	if parent != "/" {
		f.fetchDir(parent)
	}
	if st, err := os.Stat(lp); err == nil {
		return st, nil
	}
	info, err := f.client.Stat(f.remote(v))
	if err != nil {
		f.checkGone(err)
		return nil, err
	}
	os.MkdirAll(filepath.Dir(lp), 0755)
	if info.IsDir() {
		os.MkdirAll(lp, 0755)
	} else {
		// Sparse placeholder with the REAL remote size, so ls/Finder show it
		// correctly without downloading content.
		sp, e := os.Create(lp)
		if e == nil {
			sp.Truncate(info.Size())
			sp.Close()
			os.Chtimes(lp, info.ModTime(), info.ModTime())
		}
		f.mu.Lock()
		f.sizeHint[v] = info.Size()
		f.pending[v] = true
		f.mu.Unlock()
	}
	return os.Stat(lp)
}

func (f *mirrorFS) Rename(a, b string) error {
	os.MkdirAll(filepath.Dir(f.local(b)), 0755)
	if err := os.Rename(f.local(a), f.local(b)); err != nil {
		return err
	}
	if err := f.client.Rename(f.remote(a), f.remote(b), true); err != nil {
		f.checkGone(err)
		return err
	}
	f.clearDirty(a)
	f.markDirty(b, time.Now())
	return nil
}
func (f *mirrorFS) Remove(v string) error {
	if err := os.RemoveAll(f.local(v)); err != nil {
		return err
	}
	if err := f.client.RemoveAll(f.remote(v)); err != nil {
		// RemoveAll treats 404 as success, so no checkGone needed here.
		return err
	}
	f.clearDirty(v)
	return nil
}
func (f *mirrorFS) MkdirAll(v string, perm os.FileMode) error {
	if err := os.MkdirAll(f.local(v), perm); err != nil {
		return err
	}
	if err := f.client.MkdirAll(f.remote(v), perm); err != nil {
		f.checkGone(err)
		return err
	}
	return nil
}

// billy.Change interface: needed by go-nfs SETATTR (chmod/chown/utimes).
// WebDAV has no chmod/chown, so these apply to the local cache only.
func (f *mirrorFS) Chmod(v string, mode os.FileMode) error {
	return os.Chmod(f.local(key(v)), mode)
}
func (f *mirrorFS) Lchown(v string, uid, gid int) error {
	// Local chown requires privileges; ignore gracefully (WebDAV has no owner).
	return nil
}
func (f *mirrorFS) Chown(v string, uid, gid int) error { return f.Lchown(v, uid, gid) }
func (f *mirrorFS) Chtimes(v string, atime, mtime time.Time) error {
	return os.Chtimes(f.local(key(v)), atime, mtime)
}
func (f *mirrorFS) TempFile(dir, prefix string) (billy.File, error) {
	os.MkdirAll(f.local(dir), 0755)
	tf, err := os.CreateTemp(f.local(dir), prefix)
	if err != nil {
		return nil, err
	}
	return &mFile{File: tf, fs: f, v: path.Join(dir, filepath.Base(tf.Name()))}, nil
}
func (f *mirrorFS) ReadDir(v string) ([]os.FileInfo, error) {
	if err := f.fetchDir(v); err != nil {
		return nil, err
	}
	entries, err := os.ReadDir(f.local(v))
	if err != nil {
		return nil, err
	}
	out := make([]os.FileInfo, 0, len(entries))
	for _, e := range entries {
		if isJunk(e.Name()) {
			continue // hide Finder metadata files from the mounted volume
		}
		if info, err := e.Info(); err == nil {
			out = append(out, info)
		}
	}
	sort.Slice(out, func(i, j int) bool { return out[i].Name() < out[j].Name() })
	return out, nil
}
func (f *mirrorFS) Join(e ...string) string             { return path.Join(e...) }
func (f *mirrorFS) Separator() string                   { return "/" }
func (f *mirrorFS) Root() string                        { return f.cache }
func (f *mirrorFS) Lstat(v string) (os.FileInfo, error) { return f.Stat(v) }
func (f *mirrorFS) Symlink(t, l string) error           { return fmt.Errorf("symlinks unsupported") }
func (f *mirrorFS) Readlink(l string) (string, error)   { return "", os.ErrNotExist }
func (f *mirrorFS) Chroot(v string) (billy.Filesystem, error) {
	nf := *f
	nf.cache = f.local(v)
	nf.loaded = map[string]bool{}
	nf.listedAt = map[string]time.Time{}
	return &nf, nil
}

// mFile wraps a local *os.File; Close pushes writes back to WebDAV.
type mFile struct {
	*os.File
	fs *mirrorFS
	v  string
}

func (m *mFile) Name() string               { return filepath.Base(m.v) }
func (m *mFile) Info() (os.FileInfo, error) { return m.File.Stat() }
func (m *mFile) Lock() error                { return nil }
func (m *mFile) Unlock() error              { return nil }

// fillRange materializes the file on first real read. Strategy: on the FIRST
// read, download the WHOLE file in one GET (fast: ~20MB/s over one connection),
// not one HTTP Range request per 4KB NFS READ (that was ~1500 requests and 26s
// for a 6MB file). After the single download, every ReadAt is served locally.
// Browsing (Stat/ReadDir/Open+Seek) never calls this, so it stays on-demand.
func (m *mFile) fillRange(off int64, length int) error {
	m.fs.mu.Lock()
	pending := m.fs.pending[m.v]
	m.fs.mu.Unlock()
	if !pending || length <= 0 {
		return nil
	}
	// Serialize so only one goroutine downloads this file.
	m.fs.mu.Lock()
	if !m.fs.pending[m.v] {
		m.fs.mu.Unlock()
		return nil
	}
	waiter := false
	if m.fs.uploading[m.v] {
		waiter = true
		m.fs.mu.Unlock()
		// wait for the other downloader to finish
		for i := 0; i < 600; i++ {
			m.fs.mu.Lock()
			done := !m.fs.pending[m.v]
			m.fs.mu.Unlock()
			if done {
				break
			}
			time.Sleep(50 * time.Millisecond)
		}
	} else {
		m.fs.uploading[m.v] = true
		m.fs.mu.Unlock()
		defer func() {
			m.fs.mu.Lock()
			delete(m.fs.uploading, m.v)
			m.fs.mu.Unlock()
		}()
		if err := m.fs.fetchFile(m.v); err != nil {
			return err
		}
	}
	// Both downloader and waiters must re-open the fd: the cache file was
	// replaced by fetchFile, so our old fd may still point at the sparse file.
	cur, _ := m.File.Seek(0, io.SeekCurrent)
	m.File.Close()
	var err error
	m.File, err = os.Open(m.fs.local(m.v))
	if err != nil {
		return err
	}
	_ = waiter
	m.File.Seek(cur, io.SeekStart)
	return nil
}

// Read and ReadAt fill only the requested range before serving it locally.
func (m *mFile) Read(p []byte) (int, error) {
	off, _ := m.File.Seek(0, io.SeekCurrent)
	if err := m.fillRange(off, len(p)); err != nil {
		return 0, err
	}
	return m.File.Read(p)
}
func (m *mFile) ReadAt(p []byte, off int64) (int, error) {
	if err := m.fillRange(off, len(p)); err != nil {
		return 0, err
	}
	return m.File.ReadAt(p, off)
}

func (m *mFile) Write(p []byte) (int, error) {
	return m.File.Write(p)
}
func (m *mFile) WriteAt(p []byte, off int64) (int, error) {
	return m.File.WriteAt(p, off)
}

func (m *mFile) Close() error {
	if err := m.File.Close(); err != nil {
		return err
	}
	// Refresh the in-memory timestamp only (go-nfs opens/closes on every WRITE
	// chunk). Do NOT touch the sidecar here: rewriting it per chunk caused
	// heavy disk churn and kept the quiet-period from ever being reached.
	// The marker was already written by markDirty and is cleared on sync.
	if !isJunk(path.Base(m.v)) {
		m.fs.mu.Lock()
		if _, ok := m.fs.dirty[m.v]; ok {
			m.fs.dirty[m.v] = time.Now()
		}
		m.fs.mu.Unlock()
	}
	return nil
}

// ---------- main ----------

func main() {
	url := flag.String("url", "", "WebDAV base URL (required, e.g. https://nas.example.com:5006/)")
	user := flag.String("user", "", "WebDAV username")
	pass := flag.String("pass", "", "WebDAV password")

	// Two knobs that matter:
	//  serverName : name shown in Finder sidebar under "Connected Servers"
	//               (written to /etc/hosts so macOS can resolve it).
	//  remotePath : which WebDAV folder becomes the ROOT of the mounted disk.
	//  volumePath : local mount path; its last component is the Finder disk name.
	//               e.g. "~/folder1" -> disk "folder1", contents of remotePath.
	serverName := flag.String("server-name", "NAS",
		"server name shown in Finder sidebar (added to /etc/hosts unless -no-hosts)")
	remotePath := flag.String("remote-path", "/",
		"WebDAV folder to mount as the disk root, e.g. /迅雷下载")
	volumePath := flag.String("volume-path", "",
		"local mount path; last component is the Finder disk name (default /Volumes/NAS)")

	// Backwards-compatible aliases (deprecated; use the long names above).
	oldName := flag.String("name", "", "(deprecated) alias of -server-name")
	oldRemote := flag.String("remote", "", "(deprecated) alias of -remote-path")
	oldVolume := flag.String("volume-name", "", "(deprecated) alias of -volume-path")
	oldMount := flag.String("mount", "", "(deprecated) alias of -volume-path")

	listen := flag.String("listen", "127.0.0.1:52199", "NFS listen address")
	warmupDepth := flag.Int("warmup-depth", 3, "directory levels to pre-list in background on startup (0 disables)")
	dirTTLSec := flag.Int("dir-cache-ttl", 30, "seconds before re-listing a directory to pick up remote changes (0 disables refresh)")
	insecure := flag.Bool("insecure", false, "skip TLS verification")
	cacheDir := flag.String("cache", "", "local cache dir (default ~/.webdav-mount/cache)")
	noHosts := flag.Bool("no-hosts", false, "don't touch /etc/hosts (server shows as localhost)")
	installLogin := flag.Bool("install-login", false, "install a LoginDaemon for this volume using current args, then exit (requires sudo)")
	uninstallLogin := flag.Bool("uninstall-login", false, "remove the LoginDaemon for this volume, then exit (requires sudo)")
	dbg := flag.Bool("debug", false, "debug logging")
	flag.Parse()
	debug = *dbg
	// Uninstall only needs the volume path; handle it before any required-arg
	// checks so `-uninstall-login` works with just --volume-path.
	if *uninstallLogin {
		if os.Geteuid() != 0 {
			log.Fatal("需要 sudo 运行以管理登录启动")
		}
		vp := *volumePath
		if vp == "" {
			if *oldVolume != "" {
				vp = *oldVolume
			} else if *oldMount != "" {
				vp = *oldMount
			}
		}
		if vp == "" {
			log.Fatal("卸载需要指定 --volume-path")
		}
		label := "com.luxury.webdavmount." + filepath.Base(vp)
		exec.Command("launchctl", "bootout", "system/"+label).Run()
		os.Remove("/Library/LaunchDaemons/" + label + ".plist")
		fmt.Printf("已卸载登录启动: %s\n", label)
		return
	}
	if *url == "" {
		log.Fatal("provide -url (WebDAV base URL)")
	}
	if *user == "" || *pass == "" {
		log.Fatal("provide -user and -pass")
	}
	// Resolve aliases.
	if *oldName != "" && *serverName == "NAS" {
		*serverName = *oldName
	}
	if *oldRemote != "" && *remotePath == "/" {
		*remotePath = *oldRemote
	}
	if *oldVolume != "" && *volumePath == "" {
		*volumePath = *oldVolume
	}
	if *oldMount != "" && *volumePath == "" {
		*volumePath = *oldMount
	}
	if *cacheDir == "" {
		h, _ := os.UserHomeDir()
		*cacheDir = filepath.Join(h, ".webdav-mount", "cache")
	}
	// Expand ~ and default to /Volumes/NAS (macOS standard mount location).
	home, _ := os.UserHomeDir()
	if *volumePath == "" {
		*volumePath = "/Volumes/NAS"
	} else if strings.HasPrefix(*volumePath, "~/") {
		*volumePath = filepath.Join(home, (*volumePath)[2:])
	} else if *volumePath == "~" {
		*volumePath = home
	}
	volumeName := filepath.Base(*volumePath)
	mountPoint := *volumePath
	if !*noHosts {
		if err := ensureHosts(*serverName); err != nil {
			log.Printf("hosts update failed (server shows as localhost): %v", err)
		}
	}

	// Login-start install: use the current full command to build a LaunchDaemon.
	if *installLogin {
		label := "com.luxury.webdavmount." + volumeName
		plistPath := "/Library/LaunchDaemons/" + label + ".plist"
		if os.Geteuid() != 0 {
			log.Fatal("需要 sudo 运行以管理登录启动")
		}
		// Build ProgramArguments from the exact args used to invoke us, minus
		// the management flags themselves (avoid re-install loops on boot).
		// Use the EXACT binary that is running `install-login`, so the plist
		// always references a binary that understands these flags. (A stale
		// brew binary may lack newer flags like -warmup-depth.)
		exe, _ := os.Executable()
		args := []string{exe}
		for _, a := range os.Args[1:] {
			if a == "-install-login" || a == "--install-login" ||
				a == "-uninstall-login" || a == "--uninstall-login" {
				continue
			}
			args = append(args, a)
		}
		port := portOf(*listen)
		xmlArgs := ""
		for _, a := range args {
			xmlArgs += "        <string>" + xmlEscape(a) + "</string>\n"
		}
		plist := fmt.Sprintf(`<?xml version="1.0" encoding="UTF-8"?>
<!DOCTYPE plist PUBLIC "-//Apple//DTD PLIST 1.0//EN" "http://www.apple.com/DTDs/PropertyList-1.0.dtd">
<plist version="1.0">
<dict>
    <key>Label</key>
    <string>%s</string>
    <key>ProgramArguments</key>
    <array>
%s    </array>
    <key>RunAtLoad</key>
    <true/>
    <key>KeepAlive</key>
    <true/>
    <key>StandardOutPath</key>
    <string>/tmp/wm-%s.log</string>
    <key>StandardErrorPath</key>
    <string>/tmp/wm-%s.err</string>
</dict>
</plist>
`, label, xmlArgs, port, port)
		tmp := "/tmp/" + label + ".plist"
		if err := os.WriteFile(tmp, []byte(plist), 0644); err != nil {
			log.Fatalf("写 plist 失败: %v", err)
		}
		exec.Command("cp", tmp, plistPath).Run()
		exec.Command("chown", "root:wheel", plistPath).Run()
		exec.Command("chmod", "644", plistPath).Run()
		exec.Command("launchctl", "bootout", "system/"+label).Run() // ignore if not loaded
		if out, err := exec.Command("launchctl", "bootstrap", "system", plistPath).CombinedOutput(); err != nil {
			log.Fatalf("加载 plist 失败: %v %s", err, out)
		}
		fmt.Printf("已安装登录启动: %s\n  配置: %s\n", label, plistPath)
		return
	}

	client := gowebdav.NewClient(*url, *user, *pass)
	baseTransport := &http.Transport{TLSClientConfig: &tls.Config{InsecureSkipVerify: *insecure}}
	client.SetTransport(baseTransport)
	client.SetTimeout(60 * time.Second)

	fs := newMirrorFS(client, *remotePath, *cacheDir, time.Duration(*dirTTLSec)*time.Second)
	if _, err := fs.client.Stat(fs.remote("/")); err != nil {
		log.Fatalf("WebDAV root unreachable: %v", err)
	}
	// When the remote share is gone (renamed/deleted), umount and exit so this
	// volume disappears cleanly instead of hanging around in a broken state.
	fs.onGone = func() {
		log.Printf("remote share %q is gone (404); unmounting %s", *remotePath, mountPoint)
		exec.Command("umount", "-f", mountPoint).Run()
		os.Exit(0)
	}
	go fs.syncLoop()
	// Light warmup: just the top level. Deeper dirs are prefetched lazily
	// (siblings) when one is actually accessed, avoiding a full-tree scan.
	if *warmupDepth > 0 {
		go fs.warmup(*warmupDepth)
	}

	cacheHandler := &noReaddirCache{CachingHandler: nfshelpers.NewCachingHandler(nfshelpers.NewNullAuthHandler(fs), 1024).(*nfshelpers.CachingHandler)}
	listener, err := net.Listen("tcp", *listen)
	if err != nil {
		log.Fatalf("listen: %v", err)
	}
	fmt.Printf("webdav-mount on %s\n", listener.Addr())
	fmt.Printf("  server name (sidebar): %s\n", *serverName)
	fmt.Printf("  volume name (Finder) : %s\n", volumeName)
	fmt.Printf("  remote path (root)   : %s\n", *remotePath)
	fmt.Printf("  mount point          : %s\n", mountPoint)
	fmt.Printf("mount: sudo mount_nfs -o vers=3,tcp,port=%s,mountport=%s,nolocks,soft,timeo=50,retrans=3,acdirmin=0,acdirmax=0,acregmin=0,acregmax=0 %s:/ '%s'\n",
		portOf(*listen), portOf(*listen), *serverName, mountPoint)

	go autoMount(*serverName, *listen, mountPoint)

	sig := make(chan os.Signal, 1)
	signal.Notify(sig, syscall.SIGINT, syscall.SIGTERM)
	go func() {
		<-sig
		close(fs.stop)
		fs.syncAll()
		exec.Command("umount", "-f", mountPoint).Run()
		listener.Close()
	}()
	if err := nfs.Serve(listener, cacheHandler); err != nil {
		log.Fatalf("serve: %v", err)
	}
}

func ensureHosts(name string) error {
	if name == "" || name == "localhost" {
		return nil
	}
	data, err := os.ReadFile("/etc/hosts")
	if err != nil {
		return err
	}
	for _, l := range strings.Split(string(data), "\n") {
		for _, f := range strings.Fields(l) {
			if f == name {
				return nil
			}
		}
	}
	f, err := os.OpenFile("/etc/hosts", os.O_APPEND|os.O_WRONLY, 0644)
	if err != nil {
		return err
	}
	defer f.Close()
	_, err = f.WriteString("\n127.0.0.1\t" + name + "\n")
	return err
}

func autoMount(name, listen, mp string) {
	time.Sleep(400 * time.Millisecond)
	os.MkdirAll(mp, 0755)
	port := portOf(listen)
	out, err := exec.Command("mount_nfs", "-o",
		fmt.Sprintf("vers=3,tcp,port=%s,mountport=%s,nolocks,soft,timeo=50,retrans=3,acdirmin=0,acdirmax=0,acregmin=0,acregmax=0", port, port),
		name+":/", mp).CombinedOutput()
	if err != nil {
		log.Printf("mount failed: %v %s", err, out)
	} else {
		fmt.Printf("mounted at %s\n", mp)
	}
}
func portOf(addr string) string {
	_, p, _ := net.SplitHostPort(addr)
	if p == "" {
		return "2049"
	}
	return p
}
