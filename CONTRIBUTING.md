# Contributing Guide

## Two-Person Contribution Model
This project currently has 2 students (maximum allowed: 3). Work is split into clearly defined ownership areas and shared integration responsibilities.

## Meaningful GitHub Commits
- Each student must make **at least 5 meaningful commits** during the project.
- A meaningful commit should represent a real unit of progress (configuration, ingestion logic, processing logic, analytics logic, tests, or documentation).
- Avoid large one-time commits; prefer traceable incremental progress.

## Branch-Based Development
- Do not work directly on the default branch.
- Create feature branches for each major task.
- Use branch names that describe the work (for example: `feature/hdfs-setup`, `feature/spark-preprocessing`).

## Pull Requests
- Open a pull request for each completed feature branch.
- Include a summary of changes, validation steps, and affected components.
- Request peer review before merging.

## Testing Before Merging
- Run relevant checks/tests before submitting or merging pull requests.
- Validate that changes do not break existing workflows.
- For distributed components, include verification notes for environment/cluster behavior when applicable.

## Individual Contribution Requirements
- Individual performance is evaluated from GitHub history (commits + PR activity).
- Commits and PRs should clearly indicate which student implemented which part.
- Keep documentation updated alongside code changes to reflect real progress.
