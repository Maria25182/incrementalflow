from setuptools import setup, find_packages

with open("README.md", "r", encoding="utf-8") as fh:
    long_description = fh.read()

setup(
    name="incrementalflow",
    version="0.1.0",
    author="Maria Antonia Bermudez Cardona",
    author_email="maria212502@gmail.com",
    description="The definitive framework for incremental data loading in PySpark and Delta Lake",
    long_description=long_description,
    long_description_content_type="text/markdown",
    url="https://github.com/Maria25182/incrementalflow",
    package_dir={"": "src"},
    packages=find_packages(where="src"),
    classifiers=[
        "Development Status :: 4 - Beta",
        "Intended Audience :: Developers",
        "Topic :: Software Development :: Libraries :: Python Modules",
        "Topic :: Database",
        "License :: OSI Approved :: MIT License",
        "Programming Language :: Python :: 3",
        "Programming Language :: Python :: 3.8",
        "Programming Language :: Python :: 3.9",
        "Programming Language :: Python :: 3.10",
        "Programming Language :: Python :: 3.11",
    ],
    python_requires=">=3.8",
    install_requires=[
        "pyspark>=3.0.0",
        "delta-spark>=2.0.0",
    ],
    extras_require={
        "dev": [
            "pytest>=7.0.0",
            "pytest-cov>=4.0.0",
            "black>=23.0.0",
            "flake8>=6.0.0",
            "mypy>=1.0.0",
        ],
        "aws": [
            "boto3>=1.26.0",
        ],
        "monitoring": [
            "datadog>=0.45.0",
        ],
    },
    entry_points={
        "console_scripts": [
            "incrementalflow=incrementalflow.cli:main",
        ],
    },
    include_package_data=True,
    keywords=[
        "pyspark",
        "delta-lake",
        "incremental",
        "data-engineering",
        "etl",
        "data-pipeline",
        "watermark",
        "upsert",
        "merge",
        "scd",
    ],
)
