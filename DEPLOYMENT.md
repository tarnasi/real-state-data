# Deployment Guide

This project uses GitHub Actions to automatically test, lint, and deploy to your server via SSH.

## GitHub Actions Workflows

### 1. Test & Lint Workflow (`test-lint.yml`)
- **Trigger**: Push to `main` or `develop` branches, or any Pull Request
- **Actions**:
  - Runs Python linting (flake8)
  - Checks code formatting (Black)
  - Runs tests (if any)
  - Uploads coverage reports

### 2. Deploy Workflow (`deploy.yml`)
- **Trigger**: Push to `main` branch (automatic) or manual trigger
- **Actions**:
  - Pulls latest code from GitHub
  - Installs/updates Python dependencies
  - Pulls and starts Docker containers
  - Runs verification checks

## Setting Up SSH Deployment

### Step 1: Generate SSH Key (on your server)
```bash
# On your deployment server, generate a key if you don't have one
ssh-keygen -t ed25519 -f ~/.ssh/github_deploy_key -N ""

# Display the private key (you'll need to copy this)
cat ~/.ssh/github_deploy_key

# Add the public key to authorized_keys
cat ~/.ssh/github_deploy_key.pub >> ~/.ssh/authorized_keys
chmod 600 ~/.ssh/authorized_keys
```

### Step 2: Add GitHub Secrets
Go to your GitHub repository → **Settings** → **Secrets and variables** → **Actions** → **New repository secret**

Add these secrets:

| Secret Name | Value | Example |
|---|---|---|
| `DEPLOY_HOST` | Your server's hostname or IP | `example.com` or `192.168.1.100` |
| `DEPLOY_USER` | SSH username | `ubuntu` or `ec2-user` |
| `DEPLOY_PATH` | Path to your project on server | `/home/deploy/uae-realestate-pipeline` |
| `DEPLOY_SSH_KEY` | Contents of private key (entire file) | `-----BEGIN OPENSSH PRIVATE KEY-----...` |
| `SLACK_WEBHOOK` | (Optional) Slack webhook for notifications | `https://hooks.slack.com/services/...` |

### Step 3: Prepare Your Server

```bash
# 1. Create deployment user (if needed)
sudo useradd -m -s /bin/bash deploy

# 2. Set up project directory
sudo mkdir -p /home/deploy/uae-realestate-pipeline
sudo chown deploy:deploy /home/deploy/uae-realestate-pipeline

# 3. Clone repository (as deploy user)
cd /home/deploy/uae-realestate-pipeline
git clone https://github.com/YOUR_USERNAME/uae-realestate-pipeline.git .

# 4. Create virtual environment
python3 -m venv .venv

# 5. Create .env file with your server-specific settings
cp .env.example .env
nano .env  # Edit with your values
```

### Step 4: Test SSH Access from GitHub Actions

You can test if the SSH connection works by manually triggering the workflow:

1. Go to **Actions** tab
2. Select **Deploy to Server** workflow
3. Click **Run workflow**
4. Check the logs to verify connection

## Server Deployment Requirements

Ensure your server has:
- **Git** installed: `git --version`
- **Docker & Docker Compose**: `docker --version && docker compose --version`
- **Python 3.8+**: `python3 --version`
- **SSH access** with your GitHub public key in `~/.ssh/authorized_keys`

## Security Best Practices

✅ **DO:**
- Use strong SSH keys (ed25519 recommended)
- Rotate keys periodically
- Use specific deployment users (not root)
- Keep `.env` secure on your server
- Review logs after each deployment

❌ **DON'T:**
- Commit `.env` file to GitHub
- Use weak passwords
- Share SSH keys in plaintext
- Leave unnecessary ports open
- Store secrets in code or comments

## Troubleshooting

### SSH Connection Failed
```bash
# Test SSH connection manually
ssh -i /path/to/key deploy@example.com "echo 'SSH works!'"

# Check if key is in authorized_keys
ssh deploy@example.com "cat ~/.ssh/authorized_keys"
```

### Git Checkout Failed
Ensure the deploy user has git configured:
```bash
sudo -u deploy git config --global user.name "Deploy Bot"
sudo -u deploy git config --global user.email "deploy@example.com"
```

### Docker Permission Issues
```bash
# Add deploy user to docker group
sudo usermod -aG docker deploy

# Apply group changes
newgrp docker
```

### Application Errors After Deploy
Check the application logs:
```bash
# SSH into server
ssh deploy@example.com

# Check Docker logs
docker compose -f /path/to/project/docker-compose.yml logs -f

# Check Python app logs
tail -f /path/to/project/logs/app.log
```

## Manual Deployment (without GitHub Actions)

If you need to deploy manually:

```bash
# SSH into your server
ssh deploy@example.com

# Navigate to project
cd /home/deploy/uae-realestate-pipeline

# Pull latest code
git fetch origin main
git checkout origin/main

# Update dependencies
source .venv/bin/activate
pip install -r requiremenets.txt

# Restart services
docker compose pull
docker compose up -d

# Verify
python app/verify.py
```

## Rolling Back a Deployment

If something goes wrong:

```bash
# SSH into server
ssh deploy@example.com
cd /home/deploy/uae-realestate-pipeline

# Check git history
git log --oneline -10

# Checkout previous version
git checkout COMMIT_HASH

# Rebuild and restart
docker compose pull
docker compose up -d
```

## Next Steps

1. ✅ Push your code to GitHub
2. ✅ Create GitHub secrets for deployment
3. ✅ Test with manual workflow trigger
4. ✅ Monitor the Actions logs
5. ✅ Set up Slack notifications (optional)

For more GitHub Actions documentation, see: https://docs.github.com/en/actions
