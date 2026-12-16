import java.sql.Connection;
import java.sql.SQLException;
import java.time.LocalDateTime;
import org.springframework.batch.core.BatchStatus;
import org.springframework.batch.core.ExitStatus;
import org.springframework.batch.core.JobParameters;
import org.springframework.batch.core.JobParametersBuilder;
import org.springframework.batch.core.job.builder.JobBuilder;
import org.springframework.batch.core.launch.support.TaskExecutorJobLauncher;
import org.springframework.batch.core.repository.JobExecutionAlreadyRunningException;
import org.springframework.batch.core.repository.JobInstanceAlreadyCompleteException;
import org.springframework.batch.core.repository.JobRepository;
import org.springframework.batch.core.repository.support.JobRepositoryFactoryBean;
import org.springframework.batch.core.step.builder.StepBuilder;
import org.springframework.batch.repeat.RepeatStatus;
import org.springframework.core.io.ClassPathResource;
import org.springframework.jdbc.datasource.DataSourceTransactionManager;
import org.springframework.jdbc.datasource.DataSourceUtils;
import org.springframework.jdbc.datasource.DriverManagerDataSource;
import org.springframework.jdbc.datasource.init.ResourceDatabasePopulator;
import org.springframework.transaction.support.TransactionSynchronization;
import org.springframework.transaction.support.TransactionSynchronizationManager;
import org.springframework.transaction.support.TransactionTemplate;

public final class BatchReplay {
    private static final String JOB = "capture";
    private static final String STEP = "post";
    private final DriverManagerDataSource source = new DriverManagerDataSource(
            "jdbc:postgresql://127.0.0.1:" + System.getenv("PGPORT") + "/postgres?connectTimeout=5&socketTimeout=60",
            "lab", System.getenv("PGPASSWORD"));
    private final DataSourceTransactionManager transactions = new DataSourceTransactionManager(source);
    private final JobParameters parameters = new JobParametersBuilder()
            .addString("snapshot", System.getenv("LAB_SNAPSHOT")).toJobParameters();
    private final JobRepository repository;

    private BatchReplay(boolean initialize) throws Exception {
        if (initialize) {
            new ResourceDatabasePopulator(new ClassPathResource(
                    "org/springframework/batch/core/schema-postgresql.sql")).execute(source);
        }
        var factory = new JobRepositoryFactoryBean();
        factory.setDataSource(source);
        factory.setTransactionManager(transactions);
        factory.afterPropertiesSet();
        repository = factory.getObject();
    }

    private void closeHaltedExecution(long expectedId) {
        var job = repository.getLastJobExecution(JOB, parameters);
        var step = repository.getLastStepExecution(job.getJobInstance(), STEP);
        if (job.getId() != expectedId || job.getStatus() != BatchStatus.STARTED
                || !job.getId().equals(step.getJobExecutionId()) || step.getStatus() != BatchStatus.STARTED
                || step.getExecutionContext().getLong("cursor") != 10000) {
            throw new IllegalStateException("not the expected halted execution");
        }
        new TransactionTemplate(transactions).executeWithoutResult(status -> {
            var now = LocalDateTime.now();
            step.setEndTime(now);
            step.setStatus(BatchStatus.FAILED);
            step.setExitStatus(ExitStatus.FAILED.addExitDescription("lab child exited 73"));
            repository.update(step);
            job.setEndTime(now);
            job.setStatus(BatchStatus.FAILED);
            job.setExitStatus(step.getExitStatus());
            repository.update(job);
        });
    }

    private void run(String mode) throws Exception {
        var step = new StepBuilder(STEP, repository).tasklet((contribution, context) -> {
            var saved = contribution.getStepExecution().getExecutionContext();
            Connection connection = DataSourceUtils.getConnection(source);
            try {
                long start = Replay.cursor(connection);
                if (start != saved.getLong("cursor", 0L)) throw new IllegalStateException("cursor mismatch");
                int posted = Replay.chunk(connection, start, mode.equals("inject") && start == 5000);
                if (posted == 0) return RepeatStatus.FINISHED;
                saved.putLong("cursor", start + posted);
                contribution.incrementWriteCount(posted);
                if (mode.equals("halt-after-commit")) {
                    TransactionSynchronizationManager.registerSynchronization(new TransactionSynchronization() {
                        @Override public void afterCommit() { Runtime.getRuntime().halt(73); }
                    });
                }
                return RepeatStatus.CONTINUABLE;
            } finally {
                DataSourceUtils.releaseConnection(connection, source);
            }
        }, transactions).build();
        var job = new JobBuilder(JOB, repository).start(step).build();
        var launcher = new TaskExecutorJobLauncher();
        launcher.setJobRepository(repository);
        launcher.afterPropertiesSet();
        try {
            var result = launcher.run(job, parameters);
            if (mode.equals("inject") && result.getStatus() == BatchStatus.FAILED
                    && result.getAllFailureExceptions().stream().anyMatch(error ->
                        error instanceof SQLException sql && "P1003".equals(sql.getSQLState()))) {
                System.out.println("injected P1003");
                return;
            }
            if (!mode.equals("resume") || result.getStatus() != BatchStatus.COMPLETED) {
                throw new IllegalStateException("unexpected execution " + result.getAllFailureExceptions());
            }
            var execution = result.getStepExecutions().iterator().next();
            long end = execution.getExecutionContext().getLong("cursor");
            System.out.printf("start=%d end=%d written=%d%n", end - execution.getWriteCount(), end,
                    execution.getWriteCount());
        } catch (JobExecutionAlreadyRunningException running) {
            if (!mode.equals("probe")) throw running;
            System.out.println("blocked-running");
        } catch (JobInstanceAlreadyCompleteException complete) {
            if (!mode.equals("repeat")) throw complete;
            System.out.println("blocked-completed");
        }
    }

    public static void main(String[] args) throws Exception {
        var batch = new BatchReplay(args[0].equals("inject"));
        if (args[0].equals("close-halted")) batch.closeHaltedExecution(Long.parseLong(args[1]));
        else batch.run(args[0]);
    }
}
