"""Job cohort shared by the baseline matchers and matcher-shift analysis."""


def sample_jobs(jobs, max_jobs):
    from pyspark.sql import functions as sf

    if max_jobs is None:
        return jobs
    if max_jobs < 1:
        raise ValueError("baseline_job_sample must be positive")
    return jobs.orderBy(sf.xxhash64("job_id"), "job_id").limit(max_jobs)
