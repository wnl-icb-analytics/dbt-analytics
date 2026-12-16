{% macro publish_doccla_cohort() %}
    {# Require the cohort, the key checks and the schema check in the same successful build. #}
    {% if execute and flags.WHICH == 'build' %}
        {% set built = [] %}
        {% set checked = [] %}
        {% set schema_checked = [] %}
        {% set failed = [] %}
        {% for result in results %}
            {% if result.status in ['fail', 'error', 'runtime error'] %}
                {% do failed.append(result.node.unique_id) %}
            {% elif result.node.unique_id == 'model.wnl_analytics.myria_doccla_share_cohort' and result.status == 'success' %}
                {% do built.append(result.node.unique_id) %}
            {% elif result.node.unique_id == 'test.wnl_analytics.myria_doccla_cohort_integrity' and result.status == 'pass' %}
                {% do checked.append(result.node.unique_id) %}
            {% elif result.node.unique_id == 'test.wnl_analytics.myria_doccla_share_schema' and result.status == 'pass' %}
                {% do schema_checked.append(result.node.unique_id) %}
            {% endif %}
        {% endfor %}
        {% if built and checked and schema_checked and not failed %}
            {% if target.name in ['prod', 'snowflake-prod'] %}
                call ACCOUNT_ADMIN.OUTBOUND_SHARING.PUBLISH_DOCCLA_COHORT('{{ invocation_id }}')
            {% else %}
                {{ log('Doccla cohort passed. Publication is disabled on ' ~ target.name, info=true) }}
            {% endif %}
        {% elif built %}
            {{ log('Doccla release skipped. Check build failures and the cohort integrity and schema test results.', info=true) }}
        {% endif %}
    {% endif %}
{% endmacro %}
