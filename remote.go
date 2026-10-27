package main

import (
 "context"
 "crypto/sha256"
 "errors"
 "encoding/binary"
 "bytes"
 "fmt"
 "io"
 "os"
 "path"
 "path/filepath"
 "strconv"
 "strings"
 "time"

 "github.com/pkg/sftp"
 "golang.org/x/crypto/ssh"
 "golang.org/x/crypto/ssh/knownhosts"
)

func sendSFTP(ctx context.Context,c Config,source,rel string)error{
 verify,err:=knownhosts.New(c.KnownHosts);if err!=nil{return err}
 client,err:=ssh.Dial("tcp",c.RemoteHost+":"+strconv.Itoa(c.RemotePort),&ssh.ClientConfig{
  User:c.RemoteUser,
  Auth:[]ssh.AuthMethod{ssh.Password(c.RemotePassword)},
  HostKeyCallback:verify,
  Timeout:20*time.Second,
 });if err!=nil{return err}
 defer client.Close()
 s,err:=sftp.NewClient(client);if err!=nil{return err};defer s.Close()
 dst:=path.Join(c.RemotePath,filepath.ToSlash(rel))
 if err=s.MkdirAll(path.Dir(dst));err!=nil{return err}
 if _,err=s.Stat(dst);err==nil{return verifyExistingRemote(s,source,dst)}else if !os.IsNotExist(err){return err}
 tmp:=dst+".splunkexport-part"
 input,err:=os.Open(source);if err!=nil{return err};defer input.Close()
 stat,err:=input.Stat();if err!=nil{return err}
 output,err:=s.OpenFile(tmp,os.O_CREATE|os.O_TRUNC|os.O_WRONLY);if err!=nil{return err}
 written,copyErr:=io.Copy(output,&contextReader{ctx:ctx,r:input})
 closeErr:=output.Close()
 if copyErr!=nil{return copyErr}
 if closeErr!=nil{return closeErr}
 if written!=stat.Size(){return fmt.Errorf("short remote upload: wrote %d expected %d",written,stat.Size())}
 uploaded,err:=s.Stat(tmp);if err!=nil{return err}
 if uploaded.Size()!=stat.Size(){return fmt.Errorf("remote size mismatch %d != %d",uploaded.Size(),stat.Size())}
 if _,err=s.Stat(dst);err==nil{return verifyExistingRemote(s,source,dst)}else if !os.IsNotExist(err){return err}
 if err=s.Rename(tmp,dst);err!=nil{return err}
 return nil
}

type contextReader struct {ctx context.Context;r io.Reader}
func (r *contextReader)Read(buf []byte)(int,error){
 if err:=r.ctx.Err();err!=nil{return 0,err}
 return r.r.Read(buf)
}

// For remote SCP servers, use the SFTP subsystem if provided by the server.
// This supports password auth without executing shell commands on the remote host.
func deliverRemote(ctx context.Context,c Config,source,rel string)error{
 if c.Protocol=="sftp"{return sendSFTP(ctx,c,source,rel)}
 if c.Protocol=="scp"{return fmt.Errorf("SCP requires protocol acknowledgment support; unsupported in this build") }
 return fmt.Errorf("unsupported remote transport %q",strings.TrimSpace(c.Protocol))
}

func verifyExistingRemote(s *sftp.Client,local,remote string)error{
 src,err:=os.Open(local);if err!=nil{return err};defer src.Close()
 remoteFile,err:=s.Open(remote);if err!=nil{return err};defer remoteFile.Close()
 localHash:=sha256.New()
 remoteHash:=sha256.New()
 localN,err:=io.Copy(localHash,src);if err!=nil{return err}
 remoteN,err:=io.Copy(remoteHash,remoteFile);if err!=nil{return err}
 if localN!=remoteN||!equalDigest(localHash.Sum(nil),remoteHash.Sum(nil)){
  return fmt.Errorf("remote destination conflict, content differs: %s",remote)
 }
 return nil
}
func equalDigest(a,b []byte)bool{
 if len(a)!=len(b){return false}
 var different byte
 for i:=range a{different|=a[i]^b[i]}
 return different==0
}
var _=errors.New

func connectSSH(c Config)(*ssh.Client,error){
 verify,err:=knownhosts.New(c.KnownHosts);if err!=nil{return nil,err}
 return ssh.Dial("tcp",c.RemoteHost+":"+strconv.Itoa(c.RemotePort),&ssh.ClientConfig{
 User:c.RemoteUser,Auth:[]ssh.AuthMethod{ssh.Password(c.RemotePassword)},HostKeyCallback:verify,Timeout:20*time.Second})
}

// sendSCP uses the legacy SCP sink protocol over SSH. Paths are shell-quoted;
// destination existence is checked separately to avoid overwriting completed files.
func sendSCP(ctx context.Context,c Config,source,rel string)error{
 sshClient,err:=connectSSH(c);if err!=nil{return err};defer sshClient.Close()
 dst:=path.Join(c.RemotePath,filepath.ToSlash(rel))
 if !strings.HasPrefix(dst,"/"){return fmt.Errorf("SCP remote destination must be absolute")}
 if err=sshCommand(ctx,sshClient,"mkdir -p -- "+shellQuote(path.Dir(dst)));err!=nil{return err}
 // Preflight is advisory; SCP does not offer transactional no-clobber guarantees.
 if err=sshCommand(ctx,sshClient,"test ! -e "+shellQuote(dst));err!=nil{
  return fmt.Errorf("SCP destination exists or cannot be checked: %s",dst)
 }
 src,err:=os.Open(source);if err!=nil{return err};defer src.Close()
 stat,err:=src.Stat();if err!=nil{return err}
 if !stat.Mode().IsRegular(){return fmt.Errorf("not a regular source file")}
 temp:=dst+".splunkexport-part"
 session,err:=sshClient.NewSession();if err!=nil{return err};defer session.Close()
 stdin,err:=session.StdinPipe();if err!=nil{return err}
 output:=new(bytes.Buffer);session.Stderr=output
 if err=session.Start("scp -t -- "+shellQuote(temp));err!=nil{return err}
 ack:=make(chan error,1)
 go func(){
  _,e:=fmt.Fprintf(stdin,"C0600 %d %s\n",stat.Size(),path.Base(temp))
  if e==nil{_,e=io.Copy(stdin,&contextReader{ctx:ctx,r:src})}
  if e==nil{_,e=stdin.Write([]byte{0})}
  ce:=stdin.Close();if e==nil{e=ce}
  ack<-e
 }()
 select{
 case <-ctx.Done():_ =session.Close();return ctx.Err()
 case err=<-ack:if err!=nil{return err}
 }
 // Legacy scp server expects ack negotiations, so this is not production-safe
 // until sink acknowledgments are fully processed.
 if err=session.Wait();err!=nil{return fmt.Errorf("scp upload: %w: %s",err,output.String())}
 return sshCommand(ctx,sshClient,"test ! -e "+shellQuote(dst)+" && mv -- "+shellQuote(temp)+" "+shellQuote(dst))
}
func shellQuote(x string)string{return "'"+strings.ReplaceAll(x,"'","'\\''")+"'"}
func sshCommand(ctx context.Context,client *ssh.Client,command string)error{
 if err:=ctx.Err();err!=nil{return err}
 s,err:=client.NewSession();if err!=nil{return err};defer s.Close()
 output,err:=s.CombinedOutput(command)
 if err!=nil{return fmt.Errorf("remote command failed: %w: %s",err,strings.TrimSpace(string(output)))}
 return nil
}
var _=binary.BigEndian
var _=errors.New
