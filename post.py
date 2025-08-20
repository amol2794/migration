import smtplib
from email import encoders
from email.mime.base import MIMEBase
from email.mime.multipart import MIMEMultipart
from email.mime.text import MIMEText
import datetime
import logging
import smtplib
import sys
from email import encoders
from email.mime.base import MIMEBase
from email.mime.multipart import MIMEMultipart
from email.mime.text import MIMEText
import pandas as pd
import streamlit as st
import pathlib
import os
from sqlalchemy import create_engine
from snowflake.sqlalchemy import URL
import snowflake.connector
import boto3
from PIL import Image
from streamlit.components.v1 import html
import psycopg2
import streamlit_extras
from streamlit_extras.switch_page_button import switch_page
from datetime import datetime
import io
import gzip
import base64
import time
from stqdm import stqdm
from time import sleep
import pyodbc
import yaml

parm_file = os.path.join(os.path.dirname(os.path.abspath(__file__)), f"connect.params")
param_file_path = pathlib.Path(parm_file)
parameters = {}
if param_file_path.exists():
    file_obj = open(parm_file)
    for line in file_obj:
        line = line.strip()
        if not line.startswith('#'):
            key_value = line.split('=')
            if len(key_value) == 2:
                parameters[key_value[0].strip()] = key_value[1].strip()

aws_key_id = parameters['aws_access_key_id']
aws_secret_key = parameters['aws_secret_access_key']
aws_bucket_name = parameters['aws_s3_Bucket_name']
aws_bucket_prefix = parameters['aws_Postsql_bucket_prefix']
def postsql(database):
    with st.form('post'):
        col1,col2 =st.columns(2)


        with open(r'C:\Users\Vikas Sony\Desktop\migrator_3.0\snowflake.yml') as file:
            snow = yaml.load(file, Loader=yaml.FullLoader)

        snowflake_account = snow["snowflake_account"]
        snowflake_user = snow["snowflake_user"]
        snowflake_password = snow["snowflake_password"]
        snowflake_database = snow["selected_database"]
        snowflake_schema = snow["selected_schema"]
        snowflake_warehouse = parameters['snowflake_warehouse']
        snowflake_stage = parameters['snowflake_stage'].upper()

        with open(r'C:\Users\Vikas Sony\Desktop\migrator_3.0\sqlserver.yml') as file:
            doc = yaml.load(file, Loader=yaml.FullLoader)

        post_sql_user = doc['post_sql_user']
        post_sql_password = doc['post_sql_password']
        post_sql_port = doc['post_sql_port']
        post_sql_hostname = doc['post_sql_host']
        post_sql_database_name = doc['post_sql_dbname']

        table_engine = create_engine(
                    f'postgresql+psycopg2://{post_sql_user}:{post_sql_password}@{post_sql_hostname}:{post_sql_port}/{post_sql_database_name}')
        engine_con = table_engine.connect()


        post_sql_database = st.selectbox(f'**{post_sql_database_name} Database**', [post_sql_database_name,] )

        kj = engine_con.execute(f"""SELECT distinct table_schema  FROM information_schema.tables where table_catalog  = '{post_sql_database}' """)
        schema = [x[0] for x in kj]
        post_sql_schema = st.selectbox(f'**{database} Schema**', schema)

        ki = engine_con.execute(
                    f""" SELECT table_name  FROM information_schema.tables where table_schema = '{post_sql_schema}'""")
        tables = [x[0] for x in ki]
        post_sql_table_name = st.multiselect(f'**{database} Tables**', tables)


        def Postgresql_db_table_list():
            table_engine = create_engine(
                f'postgresql+psycopg2://{post_sql_user}:{post_sql_password}@{post_sql_hostname}:{post_sql_port}/{post_sql_database_name}')
            engine_con = table_engine.connect()
            table_list_df = pd.read_sql(
                f""" SELECT (table_name) as "Table_name" FROM information_schema.tables WHERE table_schema = '{post_sql_schema}'; """,
                engine_con)


        def postgresql_db_table_data_extraction(table_name):
            eng = create_engine(
                f'postgresql+psycopg2://{post_sql_user}:{post_sql_password}@{post_sql_hostname}:{post_sql_port}/{post_sql_database_name}')
            sql = """ SELECT * FROM {schema_name}.{table_name} """.format(table_name=table_name,
                                                                          schema_name=post_sql_schema)
            engine_con = eng.connect()
            table_data_df = pd.read_sql(sql, engine_con)
            engine_con.close()
            eng.dispose()
            csv_data = table_data_df.to_csv(sep='|', index=None, header=True)

            s3 = boto3.client("s3", aws_access_key_id=aws_key_id, aws_secret_access_key=aws_secret_key)
            s3.put_object(Bucket=aws_bucket_name, Key=aws_bucket_prefix + '/' + table_name + '.csv', Body=csv_data)

            s3_client = boto3.client('s3')
            s3 = boto3.resource('s3', aws_access_key_id=aws_key_id, aws_secret_access_key=aws_secret_key)
            obj = s3.Bucket(aws_bucket_name).Object(f'{aws_bucket_prefix}/{table_name}.csv')
            table_data_df = pd.read_csv(obj.get()['Body'], sep='|', quotechar='"')
            return table_data_df


        def snowflake_stage_creation():
            stage_exist_sql = f"select stage_name from {snowflake_database}.INFORMATION_SCHEMA.STAGES where STAGE_SCHEMA='{snowflake_schema}' and STAGE_NAME= '{snowflake_stage}'"
            # print(stage_exist_Postgresql)
            engine = create_engine(URL(
                account=snowflake_account,
                user=snowflake_user,
                password=snowflake_password,
                database=snowflake_database,
                schema=snowflake_schema,
                warehouse=snowflake_warehouse
            ))

            connection = engine.connect()
            stage_exist = connection.execute(stage_exist_sql)
            stage_pd = pd.DataFrame(stage_exist)
            stage_creation_Postgresql = f" create  stage {snowflake_database}.{snowflake_schema}.{snowflake_stage} url ='s3://{aws_bucket_name}/{aws_bucket_prefix}/' \
                                    credentials =(aws_key_id= '{aws_key_id}', \
                                    aws_secret_key='{aws_secret_key}') "
            # print(stage_pd.empty)
            if stage_pd.empty:
                connection.execute(stage_creation_Postgresql)
                print(f"external stage {snowflake_stage} has been created..!")
            # else:
            #     print(f"external stage {snowflake_stage} has aleady existed..!")
            connection.close()


        def snowflake_table_data_load(table_data_df, table_name):
            engine = create_engine(URL(
                account=snowflake_account,
                user=snowflake_user,
                password=snowflake_password,
                database=snowflake_database,
                schema=snowflake_schema,
                warehouse=snowflake_warehouse,
            ))

            connection = engine.connect()
            snowflake_stage_creation()
            gz_file_name = table_name + '.csv'
            table_exist_sql = f"select distinct table_name from {snowflake_database}.INFORMATION_SCHEMA.tables where table_name ='{table_name}' and TABLE_SCHEMA='{snowflake_schema}'"

            print("sql is", table_exist_sql)
            table_exist = connection.execute(table_exist_sql)
            table_pd = pd.DataFrame(table_exist)
            # table_name = f"{snowflake_database}.{snowflake_schema}.{table_name}"
            # print('before')
            print(table_pd)
            snowflake_table_data_load.tables_exist = pd.read_sql(
                f"""show tables in "{snowflake_database}"."{snowflake_schema}" """, connection)
            # print('after')
            # print(tables_exist['name'])
            if table_pd.empty:
                print("Head is..", table_data_df.head(0))
                table_data_df.head(0).to_sql(name=table_name, con=connection, index=False)
                print(f"{table_name} table has been created in snowflake..!")
                # print( f"copy into {table_name} from @{snowflake_database}.{snowflake_schema}.{snowflake_stage} FILE_FORMAT = (TYPE = CSV FIELD_DELIMITER = '|') ON_ERROR=CONTINUE files=('{gz_file_name}')")
                start_time = datetime.now()
                connection.execute(
                    f"""copy into "{snowflake_database}"."{snowflake_schema}"."{table_name.upper()}" from @{snowflake_database}.{snowflake_schema}.{snowflake_stage} FILE_FORMAT = (TYPE = CSV FIELD_DELIMITER = '|' SKIP_HEADER = 1 error_on_column_count_mismatch=false) ON_ERROR=CONTINUE files=('{gz_file_name}') """)
                end_time = datetime.now()
                # total_load_time = divmod(((end_time - start_time)).total_seconds(), 60)
                total_load_time = ((end_time - start_time).total_seconds()) / 60
                # # print("load time is", total_load_time)
                load_time_list.append([gz_file_name, start_time, end_time, total_load_time])


        def Postgresql_validation_data(table_name):
            table_name = table_name
            count_sql = f"SELECT COUNT(*) from {post_sql_schema}.{table_name}"
            try:
                eng = create_engine(
                    f'postgresql+psycopg2://{post_sql_user}:{post_sql_password}@{post_sql_hostname}:{post_sql_port}/{post_sql_database_name}')
                Postgresql_row_count = pd.read_sql(count_sql, eng)
            except Exception as Argument:
                logging.exception("Table or column name not found in Postgresql")
                sys.exit('Error!')

            sf_count_sql = f""" SELECT COUNT(*) from "{snowflake_database}"."{snowflake_schema}"."{table_name.upper()}" """
            engine = create_engine(URL(
                account=snowflake_account,
                user=snowflake_user,
                password=snowflake_password,
                database=snowflake_database,
                schema=snowflake_schema,
                warehouse=snowflake_warehouse
            ))

            con = engine.connect()
            # b = con.execute(count_sql)
            sf_row_count = pd.read_sql(sf_count_sql, con)
            con.close()
            # print(b)
            final_df = pd.DataFrame(columns=['Table_name', 'Postgresql_Row_Count', 'Snowflake_Row_Count'])
            # final_df = pd.DataFrame({"name": ["table_name"], "ora_count": [a.values[0]], "snow_count": [b.values[0]]})
            # print(table_name)
            final_df['Postgresql_Row_Count'], final_df['Snowflake_Row_Count'] = [Postgresql_row_count.values[0],
                                                                                 sf_row_count.values[0]]
            final_df['Table_name'] = table_name
            return final_df


        def send_mail_notification(file_name):
            msg = MIMEMultipart()
            msg['From'] = 'vikass@booleandata.com'
            msg['To'] = 'nagarjunas@booleandata.com'
            msg['Subject'] = "Data Migration Status Notification"
            sender_email_id_password = 'Mad52728'
            body = "Data load has successfully completed and the attached file is stats of the data"
            msg.attach(MIMEText(body, 'plain'))
            file_name = file_name
            attachment = open(file_name, "rb")
            p = MIMEBase('application', 'octet-stream')
            p.set_payload((attachment).read())
            encoders.encode_base64(p)
            p.add_header('Content-Disposition', "attachment; filename= %s" % file_name)
            msg.attach(p)
            s = smtplib.SMTP('smtp.office365.com', 587)
            s.starttls()
            s.login('vikass@booleandata.com', sender_email_id_password)
            text = msg.as_string()
            s.sendmail('nagarjunas@booleandata.com', 'vikass@booleandata.com', text)
            s.quit()


        #
        #
        # if __name__ == '__main__':

        if st.form_submit_button("connect"):
            data_load_state = st.text('Loading data...')
            load_time_list = []
            start_of_process = datetime.now()
            # table_list = Postgresql_db_table_list()
            # print(table_list)
            # load_time_list = []
            validation_dataframes = pd.DataFrame(columns=['Table_name', 'Postgresql_Row_Count', 'Snowflake_Row_Count'])
            for table_name in post_sql_table_name:
                print(table_name)
                table_data_df = postgresql_db_table_data_extraction(table_name)
                snowflake_table_data_load(table_data_df, table_name)

            for table_name in post_sql_table_name:
                final = Postgresql_validation_data(table_name)
                frames = [validation_dataframes, final]
                validation_dataframes = pd.concat(frames, axis=0, ignore_index=True)
            load_time_df = pd.DataFrame(load_time_list,
                                        columns=['aws_s3_filename', 'start_time', 'end_time', 'total_load_time'])
            validation_dataframes['Difference'] = validation_dataframes['Postgresql_Row_Count'] - validation_dataframes[
                'Snowflake_Row_Count']
            final_df = [validation_dataframes, load_time_df]
            final_result_df = pd.concat(final_df, axis=1)
            # print(validation_dataframes)
            final_result_df.to_csv("Postgresql_Data_Migration_Status.csv", index=False)
            send_mail_notification("Postgresql_Data_Migration_Status.csv")
            end_of_process = datetime.now()
            print("total time taken for loading is", divmod((end_of_process - start_of_process).total_seconds(), 60))
            data_load_state.text(" ")

            for x in stqdm(range(len(post_sql_table_name)), backend=False):
                for y in stqdm(range(15), desc=f"{post_sql_table_name[x]}"):
                    sleep(0.5)
            send_mail_notification("Postgresql_Data_Migration_Status.csv")
            st.success('Data Sucessfully Migrated to Snowflake')

        if st.form_submit_button('Previous'):
            switch_page('target')

