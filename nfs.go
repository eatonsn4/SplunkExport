package main

import (
 "bufio"
 "fmt"
 "os"
 "path/filepath"
 "runtime"
 "strings"
)

// nfsMarker is an operator-created sentinel stored on the NFS share itself.
// It prevents the exporter from silently writing into an empty local mountpoint
// when the NFS server or mount is unavailable.
const nfsMarker = ".splunkexport-nfs-ready"

// requireNFSMount fails closed unless destination is an existing directory,
// the sentinel is present, and (on Linux) /proc/self/mountinfo confirms that
// the destination is inside an nfs/nfs4 filesystem. On Windows, where the
// Linux mount table is unavailable, the sentinel is the portability guard:
// operators must mount the NFS share before creating it.
func requireNFSMount(destination string) error {
 root, err := filepath.Abs(destination)
 if err != nil { return err }
 st, err := os.Stat(root)
 if err != nil { return fmt.Errorf("NFS destination unavailable %s: %w", root, err) }
 if !st.IsDir() { return fmt.Errorf("NFS destination is not a directory: %s", root) }
 marker := filepath.Join(root, nfsMarker)
 st, err = os.Stat(marker)
 if err != nil { return fmt.Errorf("NFS mount not ready: sentinel %s must exist on the mounted share: %w", marker, err) }
 if !st.Mode().IsRegular() { return fmt.Errorf("NFS mount sentinel is not a regular file: %s", marker) }
 if runtime.GOOS == "linux" {
  data, err := os.ReadFile("/proc/self/mountinfo")
  if err != nil { return fmt.Errorf("cannot inspect Linux mounts: %w", err) }
  if !pathWithinNFSMount(string(data), root) {
   return fmt.Errorf("NFS destination %s does not reside on an nfs/nfs4 mount", root)
  }
 }
 return nil
}

// pathWithinNFSMount identifies the most specific mount containing target.
// A non-NFS nested mount must not be accepted solely because a parent is NFS.
func pathWithinNFSMount(mountinfo, target string) bool {
 target = filepath.Clean(target)
 bestLen, isNFS := -1, false
 scanner := bufio.NewScanner(strings.NewReader(mountinfo))
 for scanner.Scan() {
  fields := strings.Fields(scanner.Text())
  sep := -1
  for i,v := range fields { if v == "-" { sep = i; break } }
  if sep < 6 || sep+1 >= len(fields) { continue }
  mountpoint := fields[4]
  for from,to := range map[string]string{ "\\040":" ", "\\011":"\t", "\\012":"\n", "\\134":"\\" } {
   mountpoint = strings.ReplaceAll(mountpoint,from,to)
  }
  mountpoint = filepath.Clean(mountpoint)
  if target != mountpoint && !strings.HasPrefix(target,mountpoint+string(os.PathSeparator)) && mountpoint != string(os.PathSeparator) {
   continue
  }
  if len(mountpoint)>bestLen {
   bestLen=len(mountpoint)
   fsType:=fields[sep+1]
   isNFS=fsType=="nfs"||fsType=="nfs4"
  }
 }
 return bestLen>=0 && isNFS
}

// deliveryFree validates the NFS mount before querying destination capacity.
// Local filesystem output does not require an NFS sentinel.
func deliveryFree(c Config)(uint64,error){
 if c.Protocol=="nfs" { if err:=requireNFSMount(c.Destination);err!=nil{return 0,err} }
 return diskFree(c.Destination)
}
