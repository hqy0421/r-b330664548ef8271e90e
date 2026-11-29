package cmd

import (
	"encoding/json"
	"fmt"
	"jobplane/pkg/api"
	"os"

	"github.com/spf13/cobra"
	"github.com/spf13/viper"
)

var createCmd = &cobra.Command{
	Use:   "create",
	Short: "Create a new job definition",
	Long: `Create a new job definition (blueprint) that can be run later.

Example:
  jobctl create --name "my-job" --image "alpine:latest" -c "echo" -c "hello"
  jobctl create --name "python-script" --image "python:3.11" -c "python" -c "-c" -c "print('hello')" --timeout 300
  jobctl create --name "urgent-job" --image "alpine" -c "echo" -c "high" --priority 100`,
	Run: func(cmd *cobra.Command, args []string) {
		flags := cmd.Flags()
		name, _ := flags.GetString("name")
		image, _ := flags.GetString("image")
		command, _ := flags.GetStringArray("command")
		timeout, _ := flags.GetInt("timeout")
		priority, _ := flags.GetInt("priority")
		contractJSON, _ := flags.GetString("result-contract")
		resultFile, _ := flags.GetString("result-file")

		url := viper.GetString("url")
		token := viper.GetString("token")

		if token == "" {
			cmd.Println("API token not found. Please set it using the --token flag or the JOBPLANE_TOKEN environment variable")
			return
		}

		if name == "" {
			cmd.Println("Error: --name is required")
			return
		}

		if image == "" {
			cmd.Println("Error: --image is required")
			return
		}

		if len(command) == 0 {
			cmd.Println("Error: --command is required")
			return
		}

		contract, err := readResultContract(contractJSON, resultFile)
		if err != nil {
			cmd.Printf("Error: %v\n", err)
			return
		}

		client := NewJobClient(url, token)
		req := api.CreateJobRequest{
			Name:           name,
			Image:          image,
			Command:        command,
			DefaultTimeout: timeout,
			Priority:       priority,
			ResultContract: contract,
		}

		result, err := client.CreateJob(req)
		if err != nil {
			if apiErr, ok := err.(*APIError); ok {
				cmd.Printf("Error (%d): %s\n", apiErr.StatusCode, apiErr.Message)
			} else {
				cmd.Printf("Error: %v\n", err)
			}
			return
		}

		cmd.Printf("✓ Job created!\nID: %s\nName: %s\n", result.JobID, name)
		if len(contract) > 0 {
			cmd.Printf("Result contract: %s\n", string(contract))
		}
	},
}

// readResultContract resolves the --result-contract / --result-file flags into
// the raw JSON contract sent to the API. Both flags are mutually exclusive.
func readResultContract(inline, file string) (json.RawMessage, error) {
	if inline != "" && file != "" {
		return nil, fmt.Errorf("--result-contract and --result-file are mutually exclusive")
	}
	if file != "" {
		data, err := os.ReadFile(file)
		if err != nil {
			return nil, fmt.Errorf("failed to read --result-file: %w", err)
		}
		return json.RawMessage(data), nil
	}
	if inline != "" {
		if !json.Valid([]byte(inline)) {
			return nil, fmt.Errorf("--result-contract is not valid JSON")
		}
		return json.RawMessage(inline), nil
	}
	return nil, nil
}

func init() {
	flags := createCmd.Flags()
	flags.StringP("name", "n", "", "Name of the job (required)")
	flags.StringP("image", "i", "", "Container image or 'ignored' for exec runtime (required)")
	flags.StringArrayP("command", "c", []string{}, "Command to execute (required)")
	flags.Int("timeout", 0, "Default timeout in seconds (optional)")
	flags.IntP("priority", "p", 0, "Job priority (higher is more urgent)")
	flags.String("result-contract", "", "Inline JSON result contract (see docs)")
	flags.String("result-file", "", "Path to a JSON file containing the result contract")

	rootCmd.AddCommand(createCmd)
}
