# encoding: utf-8
require_relative 'spec_helpers'
require_relative '../e2e/e2e'

RSpec.shared_context 'isolated E2E environment' do
  before do
    allow(ENV).to receive(:[]).and_call_original
    {
      'ENGINE_URL' => 'https://test.kusto.windows.net',
      'INGEST_URL' => 'https://ingest-test.kusto.windows.net',
      'TEST_DATABASE' => 'offline_db',
      'E2E_REQUIRE_SECOND_DATABASE' => nil
    }.each { |name, value| allow(ENV).to receive(:[]).with(name).and_return(value) }
    allow(ENV).to receive(:fetch).and_call_original
    allow(ENV).to receive(:fetch).with('TEST_SECOND_DATABASE', anything) { |_name, default| default }
  end
end