# Contributing to Streaming with Apache Flink

Thank you for your interest in contributing! This project welcomes contributions in the form of bug reports, feature requests, documentation improvements, and code contributions.

## 🚀 Getting Started

1. Fork the repository on GitHub
2. Clone your fork locally:
   ```bash
   git clone https://github.com/yourusername/streaming-with-apache-flink.git
   cd streaming-with-apache-flink
   ```
3. Create a new branch for your feature:
   ```bash
   git checkout -b feature/your-feature-name
   ```

## 🛠️ Development Setup

1. Install Python dependencies:
   ```bash
   uv sync
   ```

2. Download required Flink connectors:
   ```bash
   ./download-jars.sh
   ```

3. Start the development environment:
   ```bash
   docker-compose up -d
   ```

## 📝 Code Style

- Follow PEP 8 for Python code
- Use meaningful variable and function names
- Add docstrings to all functions and classes
- Keep functions focused and small
- Write comprehensive tests for new features

## 🧪 Testing

Before submitting a pull request:

1. Run linting:
   ```bash
   uv run flake8 .
   ```

2. Run tests (when available):
   ```bash
   uv run pytest
   ```

3. Test the complete pipeline:
   ```bash
   # Start services
   docker-compose up -d

   # Generate test data
   uv run python main.py

   # Run streaming job
   docker exec jobmanager /opt/flink/bin/flink run -py /opt/flink/jobs/data_stream_job_continuous.py --detached

   # Verify data flow
   docker exec postgres psql -U postgres -c "SELECT COUNT(*) FROM transactions;"
   ```

## 📋 Submitting Changes

1. Ensure your code follows the project's coding standards
2. Add or update tests as needed
3. Update documentation if you're changing functionality
4. Commit your changes with a clear commit message:
   ```bash
   git commit -m "Add feature: description of what you added"
   ```
5. Push to your fork:
   ```bash
   git push origin feature/your-feature-name
   ```
6. Create a pull request on GitHub

## 🐛 Reporting Issues

When reporting issues, please include:

- Clear description of the problem
- Steps to reproduce
- Expected vs actual behavior
- Environment details (OS, Docker version, etc.)
- Relevant logs or error messages

## 💡 Feature Requests

We welcome feature requests! Please:

- Check if the feature already exists or is planned
- Provide a clear use case
- Describe the proposed solution
- Consider backwards compatibility

## 🔍 Code Review Process

All submissions require review. We use GitHub pull requests for this process:

1. Submit your pull request
2. Automated tests will run
3. Maintainers will review your code
4. Address any requested changes
5. Once approved, your PR will be merged

## 📞 Getting Help

- Check the [README.md](README.md) for basic setup
- Review [DEBUGGING_GUIDE.md](DEBUGGING_GUIDE.md) for troubleshooting
- Open an issue for questions or problems
- Join discussions in existing issues

Thank you for contributing to make this project better! 🙌