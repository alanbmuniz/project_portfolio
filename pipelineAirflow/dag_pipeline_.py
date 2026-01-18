#
# Licensed to the Apache Software Foundation (ASF) under one
# or more contributor license agreements.  See the NOTICE file
# distributed with this work for additional information
# regarding copyright ownership.  The ASF licenses this file
# to you under the Apache License, Version 2.0 (the
# "License"); you may not use this file except in compliance
# with the License.  You may obtain a copy of the License at
#
#   http://www.apache.org/licenses/LICENSE-2.0
#
# Unless required by applicable law or agreed to in writing,
# software distributed under the License is distributed on an
# "AS IS" BASIS, WITHOUT WARRANTIES OR CONDITIONS OF ANY
# KIND, either express or implied.  See the License for the
# specific language governing permissions and limitations
# under the License.
"""
This is an example dag for a AWS EMR Pipeline.
Starting by creating a cluster, adding steps/operations, checking steps and finally when finished
terminating the cluster.
"""
from datetime import timedelta, datetime
from airflow import DAG, AirflowException
from airflow.contrib.operators.emr_add_steps_operator import EmrAddStepsOperator
from airflow.contrib.operators.emr_create_job_flow_operator import (
    EmrCreateJobFlowOperator,
)
from airflow.contrib.operators.emr_terminate_job_flow_operator import (
    EmrTerminateJobFlowOperator,
)
from airflow.contrib.sensors.emr_step_sensor import EmrStepSensor
from airflow.operators.bash_operator import BashOperator
from airflow.models import Variable
from airflow.operators.python import ShortCircuitOperator
from airflow.operators.trigger_dagrun import TriggerDagRunOperator
from airflow.utils.trigger_rule import TriggerRule


PROJECT = "projeto"
REQUESTING_AREA = "area"
JOB = "demanda"

DATALAKE_NAME = Variable.get("datalake_name")
PIPELINE_PATH = Variable.get(f"path_{REQUESTING_AREA}_{PROJECT}_{JOB}")
DATALAKE_PIPELINE_PATH = (
    f"s3://{DATALAKE_NAME}/pipelines/{PIPELINE_PATH}/inputs.json "
)

DEFAULT_ARGS = {
    'owner': 'airflow',
    'depends_on_past': False,
    'start_date': datetime(2025, 10, 13, 3, 0),
    'email': [
        'alan.muniz@saude.gov.br'],
    'email_on_failure': True,
    'email_on_retry': False
}

STEPS_SPARK_EXTRACTION = [
    {
        'Name': 'extract',
        'ActionOnFailure': 'TERMINATE_CLUSTER',
        'HadoopJarStep': {
            'Jar': 'command-runner.jar',
            'Args': [
                "spark-submit",
                "--master",
                "yarn",
                "--deploy-mode",
                "cluster",
                "--jars",
                f"s3://{DATALAKE_NAME}/jars/ojdbc8.jar",
                f"s3://{DATALAKE_NAME}/pipelines/{PIPELINE_PATH}/pipeline.py",
                '--py-files', f"s3://{DATALAKE_NAME}/libraries/default/*",
                "--step", 
                "extract",
                "-i",
                DATALAKE_PIPELINE_PATH,
                "-d",
                DATALAKE_NAME,
            ]
        }
    }
]

STEPS_SPARK_TRANSFORM = [
    {
        'Name': 'transform',
        'ActionOnFailure': 'TERMINATE_CLUSTER',
        'HadoopJarStep': {
            'Jar': 'command-runner.jar',
            'Args': [
                "spark-submit",
                "--master",
                "yarn",
                "--deploy-mode",
                "cluster",
                "--jars",
                f"s3://{DATALAKE_NAME}/jars/ojdbc8.jar",
                f"s3://{DATALAKE_NAME}/pipelines/{PIPELINE_PATH}/pipeline.py",
                '--py-files', f"s3://{DATALAKE_NAME}/libraries/default/*",
                "--step", 
                "transform",
                "-i",
                DATALAKE_PIPELINE_PATH,
                "-d",
                DATALAKE_NAME,
            ]
        }
    }
]

STEPS_SPARK_LOAD = [
    {
        'Name': 'load',
        'ActionOnFailure': 'TERMINATE_CLUSTER',
        'HadoopJarStep': {
            'Jar': 'command-runner.jar',
            'Args': [
                "spark-submit",
                "--master",
                "yarn",
                "--deploy-mode",
                "cluster",
                "--jars",
                f"s3://{DATALAKE_NAME}/jars/ojdbc8.jar",
                f"s3://{DATALAKE_NAME}/pipelines/{PIPELINE_PATH}/pipeline.py",
                '--py-files', f"s3://{DATALAKE_NAME}/libraries/default/*",
                "--step", 
                "load",
                "-i",
                DATALAKE_PIPELINE_PATH,
                "-d",
                DATALAKE_NAME,
            ]
        }
    }
]

JOB_FLOW_OVERRIDES = {
    'Name': f"[PRD] {REQUESTING_AREA} - {PROJECT} - {JOB}",
    "LogUri": f"s3://{DATALAKE_NAME}/.../",
    "ReleaseLabel": "emr-7.9.0",
    "Instances": {
        "Ec2KeyName": "",
        "Ec2SubnetId": "subnet-074d5940d8ad0c400",
        "InstanceGroups": [
            {
                "Name": "Master nodes",
                "Market": "ON_DEMAND",
                "InstanceRole": "MASTER",
                "InstanceType": "r6g.2xlarge",
                "InstanceCount": 1,
                "EbsConfiguration": {
                    "EbsBlockDeviceConfigs": [
                        {
                            "VolumeSpecification": {
                                "SizeInGB": 100,      # tamanho do volume root
                                "VolumeType": "gp3"
                            },
                            "VolumesPerInstance": 1
                        }
                    ]
                },
            },
            {
                "Name": "Slave nodes",
                "Market": "ON_DEMAND",
                "InstanceRole": "CORE",
                "InstanceType": "r6g.2xlarge",
                "InstanceCount": 2,
                "EbsConfiguration": {
                    "EbsBlockDeviceConfigs": [
                        {
                            "VolumeSpecification": {
                                "SizeInGB": 100,      # igual ao Master
                                "VolumeType": "gp3"
                            },
                            "VolumesPerInstance": 1
                        }
                    ]
                },
            },
        ],
        "TerminationProtected": False,
        "KeepJobFlowAliveWhenNoSteps": True
    },
    "Configurations": [
        {
            "Classification": "spark-defaults",
            "Properties": {
                # Usa o S3 para armazenar arquivos temporários em vez do disco local
                "spark.local.dir": f"s3://{DATALAKE_NAME}/spark-tmp/",
                # Ajuste para evitar estouro de memória em shuffles
                "spark.executor.memoryOverhead": "1024",
                # Reduz o número de partições no shuffle (ajuste conforme o volume de dados)
                "spark.sql.shuffle.partitions": "200",
                # Otimização geral de escrita
                "spark.sql.parquet.compression.codec": "snappy"
            },
        },
        {
            "Classification": "delta-defaults",
            "Properties": {"delta.enabled": "true"},
        },
        {
            "Classification": "iceberg-defaults",
            "Properties": {"iceberg.enabled": "true"},
        },
        {
            "Classification": "hive-site",
            "Properties": {
                "hive.metastore.client.factory.class": "com.amazonaws.glue.catalog.metastore.AWSGlueDataCatalogHiveClientFactory",
            },
        },
        {
            "Classification": "spark-hive-site",
            "Properties": {
                "hive.metastore.client.factory.class": "com.amazonaws.glue.catalog.metastore.AWSGlueDataCatalogHiveClientFactory",
            },
        },
    ],
    "Applications": [
        {"Name": "Spark"},
        {"Name": "Hadoop"},
        {"Name": "Hive"},
    ],
    "BootstrapActions": [
        {
            "Name": "Package_Default_7_9_0",
            "ScriptBootstrapAction": {
                "Path": f"s3://{DATALAKE_NAME}/7.9.0/bootstrap_7_9_0_full.sh"
            },
        },
        {
            "Name": "install_great_expectations",
            "ScriptBootstrapAction": {
                "Path": f"s3://{DATALAKE_NAME}/install_great_expectations.sh"
            },
        },
    ],
    "VisibleToAllUsers": True,
    "JobFlowRole": "EMR_EC2_DefaultRole",
    "ServiceRole": "EMR_DefaultRole",
    "Tags": [
        {"Key": "app", "Value": "analytics"},
        {"Key": "environment", "Value": "development"},
        {"Key": "for-use-with-amazon-emr-managed-policies", "Value": "true"},
        {"Key": "projeto:infra:aplicacao", "Value": "Datalake"},
        {"Key": "projeto:local:workload", "Value": "PIPELINE"},
        {"Key": "projeto:local:workload_project", "Value": "Outros"}
    ]

}

with DAG(
    dag_id='pipeline_',
    default_args=DEFAULT_ARGS,
    dagrun_timeout=timedelta(hours=10), # Tempo máximo de execução do DAG
    schedule_interval='0 3 * * 1', # Todas as segundas-feiras às 03:00
	catchup=False,
    tags=['tag1', 'datalake', 'redshift', 'tag4', 'producao'],
) as dag:

    send_start_notification = BashOperator(
        task_id='start_notification',
        bash_command='zabbix_sender -z 127.0.0.1 -p 00000 -s AWS_AIRFLOW -k AIRFLOW_ -o 1 -vv',
    )

    cluster_creator = EmrCreateJobFlowOperator(
        task_id='create_cluster_pipeline_',
        job_flow_overrides=JOB_FLOW_OVERRIDES,
        aws_conn_id='aws_default',
        emr_conn_id='emr_default'
    )

    step_extract = EmrAddStepsOperator(
        task_id='extract',
        job_flow_id="{{ task_instance.xcom_pull(task_ids='create_cluster_pipeline_', key='return_value') }}",
        aws_conn_id='aws_default',
        steps=STEPS_SPARK_EXTRACTION
    )

    step_extract_checker = EmrStepSensor(
        task_id='watch_extract',
        job_flow_id="{{ task_instance.xcom_pull('create_cluster_pipeline_', key='return_value') }}",
        step_id="{{ task_instance.xcom_pull(task_ids='extract', key='return_value')[0] }}",
        aws_conn_id='aws_default'
    )

    step_transform = EmrAddStepsOperator(
        task_id='transform',
        job_flow_id="{{ task_instance.xcom_pull(task_ids='create_cluster_pipeline_', key='return_value') }}",
        aws_conn_id='aws_default',
        steps=STEPS_SPARK_TRANSFORM
    )

    step_transform_checker = EmrStepSensor(
        task_id='watch_transform',
        job_flow_id="{{ task_instance.xcom_pull('create_cluster_pipeline_', key='return_value') }}",
        step_id="{{ task_instance.xcom_pull(task_ids='transform', key='return_value')[0] }}",
        aws_conn_id='aws_default'
    )
    step_load = EmrAddStepsOperator(
        task_id='load',
        job_flow_id="{{ task_instance.xcom_pull(task_ids='create_cluster_pipeline_', key='return_value') }}",
        aws_conn_id='aws_default',
        steps=STEPS_SPARK_LOAD
    )

    step_load_checker = EmrStepSensor(
        task_id='watch_load',
        job_flow_id="{{ task_instance.xcom_pull('create_cluster_pipeline_', key='return_value') }}",
        step_id="{{ task_instance.xcom_pull(task_ids='load', key='return_value')[0] }}",
        aws_conn_id='aws_default'
    )

    cluster_remover = EmrTerminateJobFlowOperator(
        task_id='remove_cluster_pipeline_',
        job_flow_id="{{ task_instance.xcom_pull(task_ids='create_cluster_pipeline_', key='return_value') }}",
        aws_conn_id='aws_default'
    )

    send_start_notification >> cluster_creator >> step_extract >> step_transform >> step_load >> step_extract_checker >> step_transform_checker >> step_load_checker >> cluster_remover