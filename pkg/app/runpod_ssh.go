package app

import (
	"context"
	"log"
	"os"
	"strings"

	"github.com/aibrix/neocloud-node/pkg/core"
	"github.com/aibrix/neocloud-node/pkg/providers/runpod"
	"golang.org/x/crypto/ssh"
)

// registerRunPodSSHKey registers the public half of the configured RunPod SSH
// private key on the account. RunPod provisions account keys only into pods
// created afterwards with startSsh, so registration runs at startup before
// any pod is created. Failure is logged and does not stop the controller:
// exec keeps working for accounts that already registered the key.
func registerRunPodSSHKey(ctx context.Context, options Options, adapters map[string]core.ProviderAdapter) {
	if !options.RunPodSSHRegisterKey || options.RunPodSSHPrivateKeyFile == "" {
		return
	}
	client, ok := findRunPodClient(adapters)
	if !ok {
		return
	}
	key, err := os.ReadFile(options.RunPodSSHPrivateKeyFile)
	if err != nil {
		log.Printf("neocloud-node: read RunPod SSH private key for registration: %v", err)
		return
	}
	signer, err := ssh.ParsePrivateKey(key)
	if err != nil {
		log.Printf("neocloud-node: parse RunPod SSH private key for registration: %v", err)
		return
	}
	publicKey := strings.TrimSpace(string(ssh.MarshalAuthorizedKey(signer.PublicKey())))
	registered, err := client.EnsureSSHKeyRegistered(ctx, publicKey)
	if err != nil {
		log.Printf("neocloud-node: register RunPod SSH public key: %v (add the matching public key in the RunPod console: https://console.runpod.io/user/credentials)", err)
		return
	}
	if registered {
		log.Printf("neocloud-node: registered RunPod SSH public key on the account; only pods created afterwards receive it")
	}
}

func findRunPodClient(adapters map[string]core.ProviderAdapter) (*runpod.Client, bool) {
	for _, adapter := range adapters {
		if client, ok := adapter.(*runpod.Client); ok {
			return client, true
		}
	}
	return nil, false
}
