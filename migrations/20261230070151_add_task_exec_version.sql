-- Modify "task_persistents" table
ALTER TABLE "task_persistents" ADD COLUMN "exec_version" bigint NOT NULL DEFAULT 0;
