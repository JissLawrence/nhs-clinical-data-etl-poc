from setuptools import setup, find_packages

with open("README.md", "r", encoding="utf-8") as fh:
    long_description = fh.read()

setup(
    name="healthcare-clinical-data-etl",
    version="1.0.0",
    author="Jiss - Data Architecture Team",
    description="Modern ETL pipeline for Healthcare Organization clinical data using medallion architecture",
    long_description=long_description,
    long_description_content_type="text/markdown",
    url="https://github.com/yourusername/healthcare-clinical-data-etl-poc",
    packages=find_packages(where="src"),
    package_dir={"": "src"},
    classifiers=[
        "Development Status :: 4 - Beta",
        "Intended Audience :: Healthcare Industry",
        "Topic :: Scientific/Engineering :: Information Analysis",
        "License :: OSI Approved :: MIT License",
        "Programming Language :: Python :: 3",
        "Programming Language :: Python :: 3.9",
        "Programming Language :: Python :: 3.10",
        "Programming Language :: Python :: 3.11",
    ],
    python_requires=">=3.9",
    install_requires=[
        "pyspark>=3.5.0",
        "delta-spark>=3.0.0",
        "pandas>=2.1.4",
        "numpy>=1.26.2",
        "pyarrow>=14.0.1",
        "azure-identity>=1.15.0",
        "azure-storage-blob>=12.19.0",
        "azure-keyvault-secrets>=4.7.0",
        "great-expectations>=0.18.8",
        "pydantic>=2.5.2",
    ],
    extras_require={
        "dev": [
            "pytest>=7.4.3",
            "pytest-cov>=4.1.0",
            "pytest-mock>=3.12.0",
            "black>=23.12.1",
            "flake8>=7.0.0",
            "pylint>=3.0.3",
            "mypy>=1.7.1",
        ],
        "docs": [
            "mkdocs>=1.5.3",
            "mkdocs-material>=9.5.2",
        ],
    },
    entry_points={
        "console_scripts": [
            "bronze-ingest=bronze.ingest_clinical_data:main",
            "silver-transform=silver.transform_clinical_data:main",
            "gold-aggregate=gold.aggregate_analytics:main",
        ],
    },
)
