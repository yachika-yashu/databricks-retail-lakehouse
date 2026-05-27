# Contributing to Databricks Retail Lakehouse ETL Pipeline

We welcome contributions! Please follow these guidelines to help improve this project.

## 📋 Code of Conduct

- Be respectful and inclusive
- Provide constructive feedback
- Focus on improving the project for everyone

## 🔄 How to Contribute

### 1. Fork & Clone
```bash
git clone https://github.com/YOUR_USERNAME/databricks-retail-lakehouse.git
cd databricks-retail-lakehouse
```

### 2. Create Feature Branch
```bash
git checkout -b feature/your-feature-name
```

### 3. Make Changes
- Follow existing code style
- Add comments for complex logic
- Update documentation as needed

### 4. Commit & Push
```bash
git add .
git commit -m "Add: Brief description of changes"
git push origin feature/your-feature-name
```

### 5. Create Pull Request
- Describe changes clearly
- Reference any related issues
- Include before/after metrics if applicable

## 📝 Contribution Areas

### High Priority
- [ ] Performance optimizations
- [ ] Additional business rules
- [ ] Error handling improvements
- [ ] Documentation updates

### Medium Priority
- [ ] Additional visualizations
- [ ] New data sources integration
- [ ] Schema improvements
- [ ] Test coverage

### Enhancement Ideas
- ML model integration for forecasting
- Automated data quality reports
- CI/CD pipeline automation
- Terraform infrastructure-as-code
- Multi-region deployment guide

## 🧪 Testing Guidelines

Before submitting:
1. Test on small dataset first
2. Verify data quality checks pass
3. Run all notebooks end-to-end
4. Check Power BI connections work

## 📚 Documentation Standards

- Update README.md for major changes
- Add comments in notebooks
- Document new business rules
- Include examples where applicable

## 🐛 Reporting Issues

When reporting bugs:
- Describe the issue clearly
- Include error messages/logs
- Specify Databricks runtime version
- Provide steps to reproduce

## ✨ Style Guide

### Notebook Naming
- Bronze: `Bronze_layer_[entity]_load.ipynb`
- Silver: `Silverlayer_[entity]_load.ipynb`
- Gold: `Goldlayer_[metric].ipynb`

### Variable Naming
- Tables: `layer_entity` (e.g., `bronze_customer`)
- DataFrames: `df_[purpose]` (e.g., `df_incremental`)
- Temporary views: `temp_[name]`

### Code Comments
```python
# Main objective
# Specific logic explanation
# Expected output/result
```

## 🚀 Release Process

1. Update version in files
2. Update CHANGELOG.md
3. Create release notes
4. Tag release in GitHub

## 📞 Questions?

- Create an issue with `[QUESTION]` tag
- Check existing discussions
- Review documentation first

---

**Thank you for contributing! 🎉**
