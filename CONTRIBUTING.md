# Contributing to UAE Real Estate Data Pipeline

Thank you for your interest in contributing! Here's how to get started.

## Development Setup

```bash
# 1. Fork and clone the repository
git clone https://github.com/YOUR_USERNAME/uae-realestate-pipeline.git
cd uae-realestate-pipeline

# 2. Create a feature branch
git checkout -b feature/your-feature-name

# 3. Setup development environment
make setup
make install

# 4. Start Docker services
make docker-up
```

## Making Changes

1. **Code Style**: Follow [PEP 8](https://www.python.org/dev/peps/pep-0008/)
   ```bash
   make lint      # Check for issues
   make format    # Auto-format with Black
   ```

2. **Testing**: Write tests for new features
   ```bash
   make test
   ```

3. **Commit Messages**: Use clear, descriptive messages
   - ✅ `feat: add producer delay option`
   - ✅ `fix: handle empty CSV files`
   - ✅ `docs: update deployment guide`
   - ❌ `update stuff`

## Submitting a Pull Request

1. Push your branch to your fork
2. Open a Pull Request with a clear description
3. Link related issues using `Closes #123`
4. Wait for CI/CD checks to pass
5. Request review from maintainers

## Running the Full Pipeline Locally

```bash
# Terminal 1: Start consumer
source .venv/bin/activate
make run-consumer

# Terminal 2: Run producer
source .venv/bin/activate
make run-producer --delay 0.01

# Terminal 3: Verify
make verify
```

## Reporting Issues

- Search existing issues first
- Include your OS, Python version, and Docker version
- Provide clear steps to reproduce
- Include error messages and logs

## Questions?

Feel free to open a discussion or contact the maintainers!
